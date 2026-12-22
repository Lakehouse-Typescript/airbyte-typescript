import { lstat, mkdir, open, rm } from 'node:fs/promises';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import { ConfigurationError } from '../core/errors.js';
import type {
  AirbyteFileTransferConfig,
  AirbyteRecordMessageFileReference,
} from '../protocol/types.js';

const SIGNATURES: Record<string, Buffer[]> = {
  'application/gzip': [Buffer.from([0x1f, 0x8b, 0x08])],
  'application/pdf': [Buffer.from('%PDF-')],
  'application/zip': [Buffer.from([0x50, 0x4b, 0x03, 0x04]), Buffer.from([0x50, 0x4b, 0x05, 0x06])],
  'image/gif': [Buffer.from('GIF87a'), Buffer.from('GIF89a')],
  'image/jpeg': [Buffer.from([0xff, 0xd8, 0xff])],
  'image/png': [Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a])],
  'image/tiff': [
    Buffer.from([0x49, 0x49, 0x2a, 0x00]),
    Buffer.from([0x4d, 0x4d, 0x00, 0x2a]),
    Buffer.from([0x49, 0x49, 0x2b, 0x00]),
    Buffer.from([0x4d, 0x4d, 0x00, 0x2b]),
  ],
};

const EXTENSION_TYPES: Record<string, string> = {
  gif: 'image/gif',
  gz: 'application/gzip',
  jpeg: 'image/jpeg',
  jpg: 'image/jpeg',
  pdf: 'application/pdf',
  png: 'image/png',
  tif: 'image/tiff',
  tiff: 'image/tiff',
  zip: 'application/zip',
};

export interface FileUploaderPolicy {
  allowedExtensions?: string[];
  allowedContentTypes?: string[];
  maxFileSizeBytes: number;
}

export function compileFileUploaderPolicy(input: {
  allowedExtensions?: string[];
  allowedContentTypes?: string[];
  maxFileSizeBytes?: number;
}): FileUploaderPolicy {
  const allowedExtensions = input.allowedExtensions?.map((value) => value.toLowerCase().replace(/^\./u, ''));
  const allowedContentTypes = input.allowedContentTypes?.map((value) => value.toLowerCase());
  if (allowedExtensions !== undefined
    && (allowedExtensions.length === 0 || allowedExtensions.some((value) => !Object.hasOwn(EXTENSION_TYPES, value)))) {
    throw new ConfigurationError('FileUploader allowed_extensions must contain supported file extensions');
  }
  if (allowedContentTypes !== undefined
    && (allowedContentTypes.length === 0 || allowedContentTypes.some((value) => !Object.hasOwn(SIGNATURES, value)))) {
    throw new ConfigurationError('FileUploader allowed_content_types must contain supported media types');
  }
  const maxFileSizeBytes = input.maxFileSizeBytes ?? 1_500_000_000;
  if (!Number.isSafeInteger(maxFileSizeBytes) || maxFileSizeBytes < 1) {
    throw new ConfigurationError('FileUploader max_file_size_bytes must be a positive safe integer');
  }
  return {
    ...(allowedExtensions === undefined ? {} : { allowedExtensions }),
    ...(allowedContentTypes === undefined ? {} : { allowedContentTypes }),
    maxFileSizeBytes,
  };
}

export async function readFileResponse(response: Response, maxFileSizeBytes: number): Promise<Buffer> {
  const declaredSize = response.headers.get('content-length')?.trim();
  if (declaredSize !== undefined && /^\d+$/u.test(declaredSize) && BigInt(declaredSize) > BigInt(maxFileSizeBytes)) {
    throw fileSizeError(maxFileSizeBytes);
  }
  const reader = response.body?.getReader();
  if (reader === undefined) return Buffer.alloc(0);
  const chunks: Buffer[] = [];
  let size = 0;
  let completed = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        completed = true;
        break;
      }
      const chunk = Buffer.from(value);
      size += chunk.length;
      if (size > maxFileSizeBytes) throw fileSizeError(maxFileSizeBytes);
      chunks.push(chunk);
    }
  } finally {
    if (!completed) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
  return Buffer.concat(chunks, size);
}

export async function stageFileResponse(
  response: Response,
  fileTransfer: AirbyteFileTransferConfig,
  streamName: string,
  filename: string,
  policy: FileUploaderPolicy,
  extractedContent?: Uint8Array,
): Promise<AirbyteRecordMessageFileReference> {
  const declaredSize = response.headers.get('content-length')?.trim();
  if (extractedContent === undefined
    && declaredSize !== undefined
    && /^\d+$/u.test(declaredSize)
    && BigInt(declaredSize) > BigInt(policy.maxFileSizeBytes)) {
    throw fileSizeError(policy.maxFileSizeBytes);
  }
  const relativeParts = [
    ...safeRelativeParts(streamName, 'stream name'),
    ...safeRelativeParts(filename, 'filename'),
  ];
  if (relativeParts.length === 0) throw new ConfigurationError('FileUploader filename must be a relative path');
  const extension = relativeParts.at(-1)!.split('.').at(-1)?.toLowerCase();
  const expectedType = policy.allowedExtensions === undefined
    ? undefined
    : extension === undefined || !policy.allowedExtensions.includes(extension)
      ? undefined
      : EXTENSION_TYPES[extension];
  if (policy.allowedExtensions !== undefined && expectedType === undefined) {
    throw new ConfigurationError('FileUploader filename has a missing or disallowed extension');
  }
  const contentType = (response.headers.get('content-type') ?? '').split(';', 1)[0]!.trim().toLowerCase();
  const declaredType = policy.allowedContentTypes === undefined
    ? undefined
    : policy.allowedContentTypes.includes(contentType)
      ? contentType
      : undefined;
  if (policy.allowedContentTypes !== undefined && declaredType === undefined) {
    throw new ConfigurationError('FileUploader response Content-Type is missing or disallowed');
  }

  const signatureTypes = [expectedType, declaredType].filter((value): value is string => value !== undefined);
  const requiredPrefixSize = signatureTypes.reduce(
    (maximum, type) => Math.max(maximum, ...SIGNATURES[type]!.map((signature) => signature.length)),
    0,
  );
  const root = resolve(fileTransfer.stagingDirectory);
  await mkdir(root, { recursive: true, mode: 0o700 });
  const target = resolve(root, ...relativeParts);
  assertContainedPath(root, target);
  await ensureDirectories(root, relativeParts.slice(0, -1));

  let handle: Awaited<ReturnType<typeof open>> | undefined;
  let size = 0;
  let receivedSize = 0;
  let createdByUs = false;
  let prefix = Buffer.alloc(0);
  let prefixChunks: Buffer[] = [];
  let signatureChecked = false;
  const writer = async (chunk: Buffer): Promise<void> => {
    size += chunk.length;
    if (size > policy.maxFileSizeBytes) throw fileSizeError(policy.maxFileSizeBytes);
    if (handle === undefined) {
      handle = await open(target, 'wx', 0o600);
      createdByUs = true;
    }
    await handle.writeFile(chunk);
  };
  const validateSignature = (): void => {
    for (const type of signatureTypes) {
      if (!SIGNATURES[type]!.some((signature) => prefix.subarray(0, signature.length).equals(signature))) {
        throw new ConfigurationError('FileUploader file bytes do not match the filename or response media type');
      }
    }
  };
  try {
    const chunks = extractedContent === undefined
      ? responseChunks(response)
      : byteChunks(extractedContent);
    for await (const chunk of chunks) {
      receivedSize += chunk.length;
      if (receivedSize > policy.maxFileSizeBytes) throw fileSizeError(policy.maxFileSizeBytes);
      if (!signatureChecked && requiredPrefixSize > 0) {
        prefixChunks.push(chunk);
        prefix = Buffer.concat([...prefixChunks]);
        if (prefix.length < requiredPrefixSize) continue;
        validateSignature();
        signatureChecked = true;
        for (const bufferedChunk of prefixChunks) await writer(bufferedChunk);
        prefixChunks = [];
      } else {
        if (!signatureChecked && requiredPrefixSize === 0) signatureChecked = true;
        await writer(chunk);
      }
    }
    if (!signatureChecked && requiredPrefixSize > 0) {
      validateSignature();
      for (const bufferedChunk of prefixChunks) await writer(bufferedChunk);
    }
    if (handle === undefined) {
      handle = await open(target, 'wx', 0o600);
      createdByUs = true;
    }
    await handle.close();
    handle = undefined;
  } catch (error) {
    await handle?.close().catch(() => undefined);
    if (createdByUs) await rm(target, { force: true }).catch(() => undefined);
    throw error;
  }

  return {
    staging_file_url: target,
    source_file_relative_path: relativeParts.join('/'),
    file_size_bytes: size,
  };
}

async function* responseChunks(response: Response): AsyncGenerator<Buffer> {
  const reader = response.body?.getReader();
  if (reader === undefined) return;
  let completed = false;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        completed = true;
        return;
      }
      yield Buffer.from(value);
    }
  } finally {
    if (!completed) await reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

async function* byteChunks(value: Uint8Array): AsyncGenerator<Buffer> {
  yield Buffer.from(value);
}

function safeRelativeParts(value: string, fieldName: string): string[] {
  if (value.length === 0 || value.includes('\0') || value.includes('\\') || isAbsolute(value)) {
    throw new ConfigurationError(`FileUploader ${fieldName} must be a valid relative path`);
  }
  const parts = value.split('/').filter((part) => part.length > 0 && part !== '.');
  if (parts.length === 0 || parts.some((part) => part === '..')) {
    throw new ConfigurationError(`FileUploader ${fieldName} must remain inside the staging directory`);
  }
  return parts;
}

async function ensureDirectories(root: string, parts: string[]): Promise<void> {
  let current = root;
  for (const part of parts) {
    current = resolve(current, part);
    assertContainedPath(root, current);
    try {
      await mkdir(current, { mode: 0o700 });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
    }
    const stats = await lstat(current);
    if (!stats.isDirectory() || stats.isSymbolicLink()) {
      throw new ConfigurationError('FileUploader path contains a non-directory entry');
    }
  }
}

function assertContainedPath(root: string, target: string): void {
  const path = relative(root, target);
  if (path === '..' || path.startsWith(`..${sep}`) || isAbsolute(path)) {
    throw new ConfigurationError('FileUploader path must remain inside the staging directory');
  }
}

function fileSizeError(maxFileSizeBytes: number): ConfigurationError {
  return new ConfigurationError(`FileUploader attachment exceeds the ${maxFileSizeBytes}-byte download limit`);
}
