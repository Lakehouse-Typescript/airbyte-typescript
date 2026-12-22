import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import { isIP } from 'node:net';

export interface ApiAuthenticationOptions {
  clientId: string;
  clientSecret: string;
  tokenSigningKey?: string;
  accessTokenLifetimeSeconds?: number;
}

export interface ApiAccessTokenResponse {
  access_token: string;
  token_type: 'Bearer';
  expires_in: number;
}

interface ApiAccessTokenPayload {
  iss: 'airbyte-typescript';
  aud: 'airbyte-public-api';
  sub: string;
  iat: number;
  exp: number;
}

const defaultAccessTokenLifetimeSeconds = 180;

export function apiAuthenticationFromEnvironment(): ApiAuthenticationOptions | undefined {
  const clientId = process.env.AIRBYTE_API_CLIENT_ID?.trim();
  const clientSecret = process.env.AIRBYTE_API_CLIENT_SECRET;
  const tokenSigningKey = process.env.AIRBYTE_API_TOKEN_SIGNING_KEY;
  if (clientId === undefined && clientSecret === undefined && tokenSigningKey === undefined) {
    return undefined;
  }
  if (!clientId || !clientSecret) {
    throw new TypeError('AIRBYTE_API_CLIENT_ID and AIRBYTE_API_CLIENT_SECRET must both be configured');
  }
  const options = {
    clientId,
    clientSecret,
    ...(tokenSigningKey === undefined ? {} : { tokenSigningKey }),
  };
  validateApiAuthenticationOptions(options);
  return options;
}

export function validateApiAuthenticationOptions(options: ApiAuthenticationOptions): void {
  if (!options.clientId.trim() || !options.clientSecret) {
    throw new TypeError('API client credentials must include a client ID and client secret');
  }
  if (options.tokenSigningKey !== undefined && options.tokenSigningKey.length === 0) {
    throw new TypeError('API token signing key must not be empty');
  }
  accessTokenLifetimeSeconds(options);
}

export function createApiAccessToken(
  options: ApiAuthenticationOptions,
  clientId: string,
  clientSecret: string,
  grantType: string,
  now = Date.now(),
): ApiAccessTokenResponse | undefined {
  if (grantType !== 'client_credentials'
    || !safeStringEqual(clientId, options.clientId)
    || !safeStringEqual(clientSecret, options.clientSecret)) {
    return undefined;
  }

  const lifetime = accessTokenLifetimeSeconds(options);
  const issuedAt = Math.floor(now / 1000);
  const payload: ApiAccessTokenPayload = {
    iss: 'airbyte-typescript',
    aud: 'airbyte-public-api',
    sub: options.clientId,
    iat: issuedAt,
    exp: issuedAt + lifetime,
  };
  const unsignedToken = base64UrlJson({ alg: 'HS256', typ: 'JWT' }) + '.' + base64UrlJson(payload);
  const signature = createHmac('sha256', signingKey(options)).update(unsignedToken).digest('base64url');
  return {
    access_token: unsignedToken + '.' + signature,
    token_type: 'Bearer',
    expires_in: lifetime,
  };
}

export function getApiAccessTokenSubject(token: string): string | undefined {
  const [headerPart, payloadPart, signaturePart, extraPart] = token.split('.');
  if (!headerPart || !payloadPart || !signaturePart || extraPart !== undefined) return undefined;
  let header: unknown;
  let payload: unknown;
  try {
    header = JSON.parse(Buffer.from(headerPart, 'base64url').toString('utf8')) as unknown;
    payload = JSON.parse(Buffer.from(payloadPart, 'base64url').toString('utf8')) as unknown;
  } catch {
    return undefined;
  }
  if (!isObject(header) || header.alg !== 'HS256' || header.typ !== 'JWT'
    || !isObject(payload)
    || payload.iss !== 'airbyte-typescript'
    || payload.aud !== 'airbyte-public-api'
    || typeof payload.sub !== 'string'
    || typeof payload.iat !== 'number'
    || typeof payload.exp !== 'number') {
    return undefined;
  }
  return payload.sub;
}

export function isApiAccessTokenValid(
  token: string,
  options: ApiAuthenticationOptions,
  now = Date.now(),
): boolean {
  const [headerPart, payloadPart, signaturePart, extraPart] = token.split('.');
  if (!headerPart || !payloadPart || !signaturePart || extraPart !== undefined) return false;

  let header: unknown;
  let payload: unknown;
  try {
    header = JSON.parse(Buffer.from(headerPart, 'base64url').toString('utf8')) as unknown;
    payload = JSON.parse(Buffer.from(payloadPart, 'base64url').toString('utf8')) as unknown;
  } catch {
    return false;
  }
  if (!isObject(header) || header.alg !== 'HS256' || header.typ !== 'JWT') return false;
  if (!isObject(payload)
    || payload.iss !== 'airbyte-typescript'
    || payload.aud !== 'airbyte-public-api'
    || payload.sub !== options.clientId
    || typeof payload.iat !== 'number'
    || typeof payload.exp !== 'number') {
    return false;
  }

  const nowSeconds = Math.floor(now / 1000);
  if (payload.iat > nowSeconds || payload.exp <= nowSeconds || payload.exp - payload.iat > 86_400) return false;

  const expectedSignature = createHmac('sha256', signingKey(options))
    .update(headerPart + '.' + payloadPart)
    .digest();
  let presentedSignature: Buffer;
  try {
    presentedSignature = Buffer.from(signaturePart, 'base64url');
  } catch {
    return false;
  }
  return presentedSignature.length === expectedSignature.length
    && timingSafeEqual(presentedSignature, expectedSignature);
}

export function isLoopbackHost(host: string): boolean {
  const normalized = host.toLowerCase().split('%')[0] ?? '';
  if (normalized === 'localhost') return true;
  const version = isIP(normalized);
  if (version === 4) return normalized.startsWith('127.');
  return version === 6 && normalized === '::1';
}

function accessTokenLifetimeSeconds(options: ApiAuthenticationOptions): number {
  const lifetime = options.accessTokenLifetimeSeconds ?? defaultAccessTokenLifetimeSeconds;
  if (!Number.isSafeInteger(lifetime) || lifetime < 60 || lifetime > 86_400) {
    throw new TypeError('Access token lifetime must be a whole number from 60 to 86400 seconds');
  }
  return lifetime;
}

function signingKey(options: ApiAuthenticationOptions): Buffer {
  return createHash('sha256')
    .update(options.tokenSigningKey ?? options.clientSecret, 'utf8')
    .digest();
}

function safeStringEqual(left: string, right: string): boolean {
  const leftHash = createHash('sha256').update(left, 'utf8').digest();
  const rightHash = createHash('sha256').update(right, 'utf8').digest();
  return timingSafeEqual(leftHash, rightHash);
}

function base64UrlJson(value: unknown): string {
  return Buffer.from(JSON.stringify(value), 'utf8').toString('base64url');
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
