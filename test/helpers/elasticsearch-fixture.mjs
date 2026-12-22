import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';

function response(status, body) {
  return { status, body };
}

function missing(name) {
  return response(404, { error: { type: 'index_not_found_exception', reason: 'no such index [' + name + ']' } });
}

function resolveIndices(indices, name) {
  if (indices.has(name)) return [name];
  return [...indices].filter(([, index]) => Object.hasOwn(index.aliases, name)).map(([key]) => key);
}

function route(indices, scrolls, method, url, raw) {
  const parts = url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
  const [name, operation, argument] = parts;
  const body = () => raw.length ? JSON.parse(raw) : {};
  const resolved = name === undefined ? [] : resolveIndices(indices, name);
  if (name === '_ingest' && operation === 'pipeline' && (method === 'PUT' || method === 'DELETE')) {
    return response(200, { acknowledged: true });
  }
  if (method === 'GET' && name === '*') {
    return response(200, Object.fromEntries([...indices].map(([key, index]) => [key, { aliases: index.aliases }])));
  }
  if (method === 'GET' && operation === '_mapping' && name?.includes(',')) {
    const names = name.split(',');
    if (names.some((key) => !indices.has(key))) return missing(name);
    return response(200, Object.fromEntries(names.map((key) => [key, { mappings: indices.get(key).mappings }])));
  }
  if (name === '_search' && operation === 'scroll') {
    const id = body().scroll_id;
    if (method === 'DELETE') {
      for (const key of Array.isArray(id) ? id : [id]) scrolls.delete(key);
      return response(200, { succeeded: true });
    }
    const cursor = scrolls.get(id);
    if (!cursor) return missing(id);
    const hits = cursor.hits.slice(cursor.offset, cursor.offset + cursor.size);
    cursor.offset += hits.length;
    return response(200, { _scroll_id: id, timed_out: false, _shards: { failed: 0 }, hits: { hits } });
  }
  if (method === 'GET' && name === '_cluster' && operation === 'health') {
    return indices.has(argument) ? response(200, { status: 'green', timed_out: false }) : missing(argument);
  }
  if (method === 'POST' && name === '_aliases') {
    const next = structuredClone(indices);
    for (const action of body().actions) {
      if (action.remove_index) {
        if (!next.delete(action.remove_index.index)) return missing(action.remove_index.index);
      } else if (action.remove) {
        const { index, alias } = action.remove;
        const entry = next.get(index);
        if (!entry || !Object.hasOwn(entry.aliases, alias)) {
          return response(404, { error: { type: 'aliases_not_found_exception' } });
        }
        delete entry.aliases[alias];
      } else if (action.add) {
        const { index, alias, ...options } = action.add;
        const entry = next.get(index);
        if (!entry) return missing(index);
        if (next.has(alias)) return response(400, { error: { type: 'invalid_alias_name_exception' } });
        if (options.is_write_index && [...next].some(([key, other]) => key !== index && other.aliases[alias]?.is_write_index)) {
          return response(400, { error: { type: 'illegal_state_exception' } });
        }
        entry.aliases[alias] = options;
      }
    }
    indices.clear();
    for (const [key, value] of next) indices.set(key, value);
    return response(200, { acknowledged: true, errors: false });
  }
  if (method === 'POST' && name === '_bulk') {
    const lines = raw.trimEnd().split('\n');
    const items = [];
    for (let i = 0; i < lines.length;) {
      const [operation, action] = Object.entries(JSON.parse(lines[i++]))[0];
      const document = operation === 'delete' ? undefined : JSON.parse(lines[i++]);
      const keys = resolveIndices(indices, action._index);
      const index = indices.get(keys[0]);
      if (!index || index.blocked) {
        items.push({ [operation]: { status: 403, error: { reason: 'index is unavailable' } } });
      } else if (operation === 'delete') {
        const found = index.docs.delete(action._id);
        items.push({ delete: { status: found ? 200 : 404, result: found ? 'deleted' : 'not_found', _index: keys[0] } });
      } else if (operation === 'update' && !index.docs.has(action._id)) {
        items.push({ update: { status: 404, error: { type: 'document_missing_exception', reason: 'document missing' } } });
      } else {
        index.docs.set(action._id, operation === 'update'
          ? { ...index.docs.get(action._id), ...document.script.params.changes } : document);
        items.push({ [operation]: { status: operation === 'update' ? 200 : 201, _index: keys[0] } });
      }
    }
    return response(200, { errors: items.some((item) => Object.values(item)[0].status >= 300), items });
  }
  if (name === undefined) return response(200, { name: 'fixture' });
  if (method === 'HEAD' && operation === undefined) return response(resolved.length ? 200 : 404, {});
  if (method === 'PUT' && operation === undefined) {
    if (resolved.length) return response(400, { error: { type: 'resource_already_exists_exception' } });
    const data = body();
    const settings = Object.fromEntries(Object.entries(data.settings ?? {}).map(([key, value]) => [
      key.startsWith('index.') ? key : 'index.' + key, value,
    ]));
    indices.set(name, { uuid: randomUUID(), mappings: data.mappings ?? {}, aliases: data.aliases ?? {}, settings,
      replicas: String(data.settings?.['index.number_of_replicas'] ?? data.settings?.number_of_replicas ?? 0),
      blocked: false, docs: new Map() });
    return response(200, { acknowledged: true, shards_acknowledged: true, index: name });
  }
  if (method === 'DELETE' && operation === undefined) {
    if (!indices.has(name)) return missing(name);
    indices.delete(name);
    return response(200, { acknowledged: true });
  }
  if (!resolved.length) return missing(name);
  const index = indices.get(resolved[0]);
  if (method === 'GET' && operation === '_alias') {
    return response(200, Object.fromEntries(resolved.map((key) => [key, { aliases: indices.get(key).aliases }])));
  }
  if (method === 'GET' && operation === '_mapping') {
    return response(200, Object.fromEntries(resolved.map((key) => [key, { mappings: indices.get(key).mappings }])));
  }
  if (method === 'PUT' && operation === '_mapping') {
    const mapping = body();
    if (mapping._meta !== undefined) index.mappings._meta = mapping._meta;
    if (mapping.properties !== undefined) index.mappings.properties = { ...index.mappings.properties, ...mapping.properties };
    return response(200, { acknowledged: true });
  }
  if (method === 'GET' && operation === '_settings') {
    return response(200, { [resolved[0]]: { settings: {
      ...index.settings,
      'index.uuid': index.uuid, 'index.number_of_replicas': index.replicas, 'index.blocks.write': String(index.blocked),
      ...(index.lifecycle ? { 'index.lifecycle.name': index.lifecycle } : {}),
    } } });
  }
  if (method === 'POST' && operation === '_refresh') {
    return response(200, { _shards: { failed: 0 } });
  }
  if (method === 'POST' && operation === '_delete_by_query') {
    const query = body().query;
    let deleted = 0;
    for (const [id, document] of index.docs) {
      const generation = document._airbyte_generation_id;
      if (query.match_all || (query.bool && (generation == null
        || generation < query.bool.should[0].range._airbyte_generation_id.lt))) {
        index.docs.delete(id);
        deleted++;
      }
    }
    return response(200, { deleted, timed_out: false, version_conflicts: 0, failures: [] });
  }
  if (method === 'GET' && operation === '_count') {
    return response(200, { count: index.docs.size, _shards: { failed: 0 } });
  }
  if (method === 'PUT' && operation === '_block' && argument === 'write') {
    index.blocked = true;
    return response(200, { acknowledged: true, shards_acknowledged: true });
  }
  if (method === 'PUT' && operation === '_settings') {
    index.blocked = body()['index.blocks.write'];
    return response(200, { acknowledged: true });
  }
  if (method === 'POST' && operation === '_clone') {
    if (!index.blocked || resolveIndices(indices, argument).length) {
      return response(400, { error: { type: 'illegal_state_exception' } });
    }
    const copy = structuredClone(index);
    copy.uuid = randomUUID();
    copy.aliases = {};
    copy.replicas = String(body().settings?.['index.number_of_replicas'] ?? 0);
    indices.set(argument, copy);
    return response(200, { acknowledged: true, shards_acknowledged: true, index: argument });
  }
  if (method === 'PUT' && operation === '_doc') {
    index.docs.set(argument, body());
    return response(201, { result: 'created' });
  }
  if (method === 'GET' && operation === '_search') {
    const hits = resolved.flatMap((key) => [...indices.get(key).docs].map(([_id, _source]) => ({ _id, _source })));
    return response(200, { hits: { hits } });
  }
  if (method === 'POST' && operation === '_search') {
    if (body().track_total_hits === false && url.searchParams.has('scroll')) {
      return response(400, { error: { reason: 'disabling track_total_hits is not allowed in a scroll context' } });
    }
    const hits = resolved.flatMap((key) => [...indices.get(key).docs].map(([_id, _source]) => ({ _id, _source })));
    const size = body().size;
    const id = randomUUID();
    scrolls.set(id, { hits, size, offset: size });
    return response(200, { _scroll_id: id, timed_out: false, _shards: { failed: 0 }, hits: { hits: hits.slice(0, size) } });
  }
  return response(400, { error: { type: 'unsupported_fixture_request' } });
}

export async function elasticsearchFixture(liveEndpoint) {
  const indices = new Map();
  const scrolls = new Map();
  const created = new Set();
  const calls = [];
  let fault;
  const server = createServer(async (req, res) => {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const raw = Buffer.concat(chunks).toString('utf8');
      const url = new URL(req.url, 'http://fixture');
      const parts = url.pathname.split('/').filter(Boolean).map(decodeURIComponent);
      const call = { method: req.method, path: url.pathname, raw };
      calls.push(call);
      const candidate = req.method === 'PUT' && parts.length === 1 && !parts[0].startsWith('_') ? parts[0]
        : req.method === 'POST' && parts[1] === '_clone' ? parts[2] : undefined;
      let outcome = fault?.({ ...call, phase: 'before' });
      if (outcome === undefined) {
        if (liveEndpoint) {
          const upstream = await fetch(liveEndpoint.replace(/\/$/u, '') + req.url, {
            method: req.method,
            headers: { ...(req.headers['content-type'] ? { 'content-type': req.headers['content-type'] } : {}), accept: 'application/json' },
            ...((req.method === 'GET' || req.method === 'HEAD' || raw.length === 0) ? {} : { body: raw }),
          });
          const text = await upstream.text();
          outcome = { status: upstream.status, body: text, encoded: true };
        } else {
          outcome = route(indices, scrolls, req.method, url, raw);
        }
        if (candidate !== undefined && outcome.status >= 200 && outcome.status < 300) created.add(candidate);
        outcome = fault?.({ ...call, phase: 'after', outcome }) ?? outcome;
      }
      if (outcome === 'drop') {
        res.destroy();
        return;
      }
      res.writeHead(outcome.status, { 'content-type': 'application/json' });
      res.end(outcome.encoded ? outcome.body : JSON.stringify(outcome.body));
    } catch (error) {
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { reason: String(error) } }));
    }
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const endpoint = 'http://127.0.0.1:' + server.address().port;
  async function request(method, path, body) {
    const res = await fetch(endpoint + '/' + path, {
      method, ...(body === undefined ? {} : { headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }),
    });
    const raw = await res.text();
    if (!res.ok) throw new Error(method + ' ' + path + ' returned ' + res.status + ': ' + raw);
    return raw.length ? JSON.parse(raw) : {};
  }
  return {
    endpoint, calls, request,
    setFault(value) { fault = value; },
    async close() {
      fault = undefined;
      await new Promise((resolve) => server.close(resolve));
      if (liveEndpoint) {
        for (const name of created) {
          if (!/^(abtest_|airbyte_tmp_abtest_|airbyte_previous_abtest_)/u.test(name)) {
            throw new Error('Unexpected fixture index: ' + name);
          }
          await fetch(liveEndpoint.replace(/\/$/u, '') + '/' + encodeURIComponent(name), { method: 'DELETE' });
        }
      }
    },
  };
}
