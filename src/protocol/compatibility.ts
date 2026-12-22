import { ProtocolCompatibilityError } from '../core/errors.js';
import { AIRBYTE_PROTOCOL_VERSION, type ConnectorSpecification } from './types.js';

export const DEFAULT_AIRBYTE_PROTOCOL_VERSION = '0.2.0';
export const SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE = Object.freeze({
  minimum: '0.0.0',
  maximum: AIRBYTE_PROTOCOL_VERSION,
});

interface ParsedProtocolVersion {
  major: string;
  minor: string;
  patch: string;
  prerelease?: string[];
}

const protocolVersionPattern = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$/u;

export function assertSupportedAirbyteProtocolVersion(
  specification: Pick<ConnectorSpecification, 'protocol_version'>,
  label = 'Connector',
): void {
  const declaredVersion: unknown = specification.protocol_version ?? DEFAULT_AIRBYTE_PROTOCOL_VERSION;
  const parsedVersion = typeof declaredVersion === 'string'
    ? parseProtocolVersion(declaredVersion)
    : undefined;
  if (!parsedVersion) {
    throw new ProtocolCompatibilityError(
      `${label} declares an invalid Airbyte protocol version ${JSON.stringify(declaredVersion)}.`,
    );
  }

  const minimum = parseProtocolVersion(SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE.minimum);
  const maximum = parseProtocolVersion(SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE.maximum);
  if (!minimum || !maximum) throw new Error('The supported Airbyte protocol version range is invalid');
  if (compareProtocolVersions(parsedVersion, minimum) < 0
    || compareProtocolVersions(parsedVersion, maximum) > 0) {
    throw new ProtocolCompatibilityError(
      `${label} declares Airbyte protocol version ${declaredVersion}, outside the supported range `
      + `${SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE.minimum}–${SUPPORTED_AIRBYTE_PROTOCOL_VERSION_RANGE.maximum}.`,
    );
  }
}

function parseProtocolVersion(value: string): ParsedProtocolVersion | undefined {
  const match = protocolVersionPattern.exec(value);
  if (!match?.[1] || !match[2] || !match[3]) return undefined;
  const prerelease = match[4]?.split('.');
  if (prerelease?.some((identifier) => /^0\d+$/u.test(identifier))) return undefined;
  return {
    major: match[1],
    minor: match[2],
    patch: match[3],
    ...(prerelease === undefined ? {} : { prerelease }),
  };
}

function compareProtocolVersions(left: ParsedProtocolVersion, right: ParsedProtocolVersion): number {
  for (const field of ['major', 'minor', 'patch'] as const) {
    const comparison = compareNumericIdentifiers(left[field], right[field]);
    if (comparison !== 0) return comparison;
  }

  if (left.prerelease === undefined && right.prerelease === undefined) return 0;
  if (left.prerelease === undefined) return 1;
  if (right.prerelease === undefined) return -1;
  const count = Math.min(left.prerelease.length, right.prerelease.length);
  for (let index = 0; index < count; index += 1) {
    const leftIdentifier = left.prerelease[index] ?? '';
    const rightIdentifier = right.prerelease[index] ?? '';
    const leftNumeric = /^\d+$/u.test(leftIdentifier);
    const rightNumeric = /^\d+$/u.test(rightIdentifier);
    const comparison = leftNumeric && rightNumeric
      ? compareNumericIdentifiers(leftIdentifier, rightIdentifier)
      : leftNumeric !== rightNumeric
        ? leftNumeric ? -1 : 1
        : leftIdentifier === rightIdentifier ? 0 : leftIdentifier < rightIdentifier ? -1 : 1;
    if (comparison !== 0) return comparison;
  }
  return Math.sign(left.prerelease.length - right.prerelease.length);
}

function compareNumericIdentifiers(left: string, right: string): number {
  if (left.length !== right.length) return left.length < right.length ? -1 : 1;
  return left === right ? 0 : left < right ? -1 : 1;
}
