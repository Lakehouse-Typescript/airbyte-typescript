import type { ClientConfig } from 'pg';

export type RedshiftSslMode = 'require' | 'verify-ca' | 'verify-full';

export function redshiftSslConfiguration(
  mode: RedshiftSslMode,
  caCertificate?: string,
): NonNullable<ClientConfig['ssl']> {
  const ca = caCertificate === undefined ? {} : { ca: caCertificate };
  if (mode === 'require') return { rejectUnauthorized: false, ...ca };
  if (mode === 'verify-ca') {
    return {
      rejectUnauthorized: true,
      checkServerIdentity: () => undefined,
      ...ca,
    };
  }
  return { rejectUnauthorized: true, ...ca };
}
