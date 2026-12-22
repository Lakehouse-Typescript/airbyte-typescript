import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { dockerConnectorCommand } from '../dist/runtime/process-actor.js';

test('maps connector files and shared channels into Docker mounts', () => {
  const directory = join(tmpdir(), 'connector-work');
  const stagingDirectory = join(tmpdir(), 'connector-staging');
  const channelDirectory = join(tmpdir(), 'connector-channel');
  const socket = join(channelDirectory, 'socket.sock');
  const command = dockerConnectorCommand('example/source:1', {
    runtime: 'podman', mountPath: '/connector', user: '1000:1000', args: ['--network', 'host'],
  });
  const fileTransfer = { directory: stagingDirectory, stagingDirectory };
  const dataChannel = { medium: 'SOCKET', format: 'JSONL', directory: channelDirectory, socketPaths: [socket] };
  const args = command.buildArgs(directory, 'read', ['--config', join(directory, 'config.json')], {
    DATA_CHANNEL_SOCKET_PATHS: socket, AIRBYTE_STAGING_DIRECTORY: stagingDirectory,
  }, { dataChannel, fileTransfer });

  assert.equal(command.command, 'podman');
  assert.deepEqual(args.slice(0, 7), ['run', '--rm', '-i', '--network', 'host', '--user', '1000:1000']);
  assert.ok(args.includes(directory + ':/connector:rw'));
  assert.ok(args.includes(stagingDirectory + ':/connector/staging/files:rw'));
  assert.ok(args.includes(channelDirectory + ':/connector/data:rw'));
  assert.ok(args.includes('DATA_CHANNEL_SOCKET_PATHS=/connector/data/socket.sock'));
  assert.ok(args.includes('AIRBYTE_STAGING_DIRECTORY=/connector/staging/files'));
  assert.deepEqual(args.slice(-4), ['example/source:1', 'read', '--config', '/connector/config.json']);
  assert.equal(command.mapPathToRuntime(socket, channelDirectory), '/connector/socket.sock');
  assert.equal(command.mapPathToHost('/connector/staging/files/nested/file', directory, fileTransfer),
    join(stagingDirectory, 'nested', 'file'));
  assert.throws(() => command.mapPathToHost('/connector/staging/files/../secret', directory, fileTransfer),
    /inside its mounted directory/u);
});

test('uses the tightest Docker CPU limit', () => {
  const command = dockerConnectorCommand('example/source:1', {
    args: ['--cpus=3.5', '--cpuset-cpus', '2-4,4-6', '--cpu-quota=200000', '--cpu-period', '100000'],
  });
  assert.equal(command.cpuLimit, 2);
  assert.equal(dockerConnectorCommand('example/source:1', { cpuLimit: 0.5 }).cpuLimit, 0.5);
  assert.throws(() => dockerConnectorCommand('example/source:1', { cpuLimit: 0 }), /cpuLimit/u);
  assert.throws(() => dockerConnectorCommand('example/source:1', { mountPath: 'relative' }), /absolute/u);
});
