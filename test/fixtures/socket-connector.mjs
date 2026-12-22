import { writeFileSync } from 'node:fs';
import { once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

const emit = (message) => process.stdout.write(JSON.stringify(message) + '\n');
const namespace = process.env.FIXTURE_NAMESPACE;
const descriptor = { name: 'items', ...(namespace === undefined ? {} : { namespace }) };
const records = [1, 2].map((id) => ({
  type: 'RECORD',
  record: { stream: 'items', ...(namespace === undefined ? {} : { namespace }),
    data: { id, name: 'item-' + id }, emitted_at: id },
}));
const extraDescriptor = { name: 'other', ...(namespace === undefined ? {} : { namespace }) };
if (process.env.FIXTURE_EXTRA_STREAM) {
  records.push({ type: 'RECORD', record: { stream: 'other',
    ...(namespace === undefined ? {} : { namespace }), data: { id: 3, name: 'other' }, emitted_at: 3 } });
}
const state = {
  type: 'STATE',
  state: {
    type: 'STREAM',
    stream: { stream_descriptor: descriptor, stream_state: { offset: 2 } },
    sourceStats: { recordCount: 2 },
  },
};
if (process.env.FIXTURE_OMIT_SOURCE_STATS) delete state.state.sourceStats;
const extraState = { type: 'STATE', state: { type: 'STREAM',
  stream: { stream_descriptor: extraDescriptor, stream_state: { offset: 1 } },
  sourceStats: { recordCount: 1 } } };
const states = process.env.FIXTURE_EXTRA_STREAM ? [state, extraState] : [state];
const paths = process.env.DATA_CHANNEL_SOCKET_PATHS?.split(',');
const method = process.argv[2];

async function connect(path) {
  for (let attempt = 0; ; attempt += 1) {
    const socket = createConnection(path);
    try {
      await once(socket, 'connect');
      return socket;
    } catch (error) {
      socket.destroy();
      if (attempt >= 200 || !['ENOENT', 'ECONNREFUSED'].includes(error.code)) throw error;
      await delay(25);
    }
  }
}

async function read() {
  if (!paths) {
    for (const record of records) emit(record);
    if (!process.env.FIXTURE_OMIT_STATE) for (const checkpoint of states) emit(checkpoint);
    return;
  }
  const sockets = await Promise.all(paths.map(connect));
  for (const [index, record] of records.entries()) {
    sockets[index % sockets.length].write(JSON.stringify(record) + '\n');
  }
  if (!process.env.FIXTURE_OMIT_STATE) {
    for (const checkpoint of states) sockets[0].write(JSON.stringify(checkpoint) + '\n');
  }
  await Promise.all(sockets.map(async (socket) => {
    socket.end();
    await once(socket, 'close');
  }));
  if (!process.env.FIXTURE_OMIT_STATE) for (const checkpoint of states) emit(checkpoint);
}

async function write() {
  const received = [];
  const pending = [];
  const accept = (line) => {
    const message = JSON.parse(line);
    if (message.type === 'RECORD') received.push(message.record);
    if (message.type === 'STATE') pending.push(message.state);
    while (pending.length && received.length >= (pending[0].sourceStats?.recordCount ?? 2)) {
      const checkpoint = pending.shift();
      emit({ type: 'STATE', state: { ...checkpoint, destinationStats: { recordCount: received.length } } });
    }
  };
  if (!paths) {
    for await (const line of createInterface({ input: process.stdin })) accept(line);
  } else {
    await Promise.all(paths.map(async (path) => {
      const server = createServer();
      const connected = once(server, 'connection');
      server.listen(path);
      await once(server, 'listening');
      const [socket] = await connected;
      for await (const line of createInterface({ input: socket })) accept(line);
      await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    }));
  }
  if (pending.length) throw new Error('Unacknowledged checkpoint');
  writeFileSync(process.env.FIXTURE_OUTPUT, JSON.stringify({
    medium: paths ? 'SOCKET' : 'STDIO', records: received,
  }));
}

if (method === 'check') {
  emit({ type: 'CONNECTION_STATUS', connectionStatus: { status: 'SUCCEEDED' } });
} else if (method === 'discover') {
  emit({ type: 'CATALOG', catalog: { streams: (process.env.FIXTURE_EXTRA_STREAM
    ? [descriptor, extraDescriptor] : [descriptor]).map((entry) => ({
    ...entry,
    json_schema: { type: 'object', properties: { id: { type: 'integer' }, name: { type: 'string' } } },
    supported_sync_modes: ['full_refresh'],
  })) } });
} else if (method === 'read') {
  await read();
} else if (method === 'write') {
  await write();
} else {
  throw new Error('Unexpected connector command');
}
