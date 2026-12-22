import { lookup } from 'node:dns/promises';
import type { LookupAddress, LookupAllOptions } from 'node:dns';
import { BlockList, type SocketConnectOpts } from 'node:net';
import { Agent } from 'undici';
import { WebhookTargetPolicyError } from '../error-definitions.js';


const blockedIPv4 = new BlockList();
for (const [address, prefix] of [
  ['0.0.0.0', 8],
  ['10.0.0.0', 8],
  ['100.64.0.0', 10],
  ['127.0.0.0', 8],
  ['169.254.0.0', 16],
  ['172.16.0.0', 12],
  ['192.0.0.0', 24],
  ['192.0.2.0', 24],
  ['192.88.99.0', 24],
  ['192.168.0.0', 16],
  ['198.18.0.0', 15],
  ['198.51.100.0', 24],
  ['203.0.113.0', 24],
  ['224.0.0.0', 4],
  ['240.0.0.0', 4],
] as const) {
  blockedIPv4.addSubnet(address, prefix, 'ipv4');
}

const globalUnicastIPv6 = new BlockList();
globalUnicastIPv6.addSubnet('2000::', 3, 'ipv6');

const nonGlobalIPv6 = new BlockList();
for (const [address, prefix] of [
  ['2001::', 23],
  ['2002::', 16],
  ['3fff::', 20],
] as const) {
  nonGlobalIPv6.addSubnet(address, prefix, 'ipv6');
}

const globallyReachableIPv6Exceptions = new BlockList();
for (const [address, prefix] of [
  ['2001:1::1', 128],
  ['2001:1::2', 128],
  ['2001:1::3', 128],
  ['2001:3::', 32],
  ['2001:4:112::', 48],
  ['2001:20::', 28],
  ['2001:30::', 28],
] as const) {
  globallyReachableIPv6Exceptions.addSubnet(address, prefix, 'ipv6');
}

const lookupTimeoutMessage = 'Webhook target DNS lookup timed out';

export { WebhookTargetPolicyError } from '../error-definitions.js';

export async function createPublicWebhookDispatcher(urlValue: string, signal: AbortSignal): Promise<Agent> {
  let url: URL;
  try {
    url = new URL(urlValue);
  } catch {
    throw new WebhookTargetPolicyError();
  }
  if ((url.protocol !== 'http:' && url.protocol !== 'https:') || url.username || url.password) {
    throw new WebhookTargetPolicyError();
  }

  const hostname = url.hostname.replace(/^\[|\]$/gu, '');
  const addresses = await lookupWithAbort(hostname, signal);
  const publicAddresses = addresses.filter(({ address, family }) => isPublicAddress(address, family));
  if (publicAddresses.length === 0) throw new WebhookTargetPolicyError();

  const pinnedAddresses = publicAddresses.map(({ address, family }) => ({ address, family }));
  const lookupPinnedAddresses: NonNullable<Extract<SocketConnectOpts, { port: number }>['lookup']> =
    (_requestedHostname, options, callback) => {
      if (options.all) {
        callback(null, pinnedAddresses);
        return;
      }
      const firstAddress = pinnedAddresses[0];
      if (firstAddress === undefined) {
        callback(Object.assign(new Error('Webhook target has no public IP addresses'), { code: 'ENOTFOUND' }), '', 0);
        return;
      }
      callback(null, firstAddress.address, firstAddress.family);
    };

  return new Agent({
    connect: {
      autoSelectFamily: true,
      lookup: lookupPinnedAddresses,
    },
  });
}

function isPublicAddress(address: string, family: number): boolean {
  if (family === 4) return !blockedIPv4.check(address, 'ipv4');
  if (family !== 6 || !globalUnicastIPv6.check(address, 'ipv6')) return false;
  return !nonGlobalIPv6.check(address, 'ipv6') || globallyReachableIPv6Exceptions.check(address, 'ipv6');
}

async function lookupWithAbort(hostname: string, signal: AbortSignal): Promise<LookupAddress[]> {
  signal.throwIfAborted();
  const pendingLookup = lookup(hostname, { all: true, verbatim: true } satisfies LookupAllOptions);
  let onAbort: (() => void) | undefined;
  const aborted = new Promise<never>((_resolve, reject) => {
    onAbort = () => reject(signal.reason ?? new Error(lookupTimeoutMessage));
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });
  });

  try {
    return await Promise.race([pendingLookup, aborted]);
  } finally {
    if (onAbort !== undefined) signal.removeEventListener('abort', onAbort);
  }
}
