import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  assert.fail('Timed out waiting for ' + description);
}

function manifest(auth, paginator) {
  const token = "{{ config['token'] }}";
  const authenticator = auth === 'bearer' ? { type: 'BearerAuthenticator', api_token: token }
    : auth === 'api_key' ? { type: 'ApiKeyAuthenticator', api_token: token,
      inject_into: { type: 'RequestOption', inject_into: 'header', field_name: 'X-API-Key' } }
      : auth === 'basic' ? { type: 'BasicHttpAuthenticator', username: "{{ config['user'] }}", password: "{{ config['pass'] }}" }
        : undefined;
  const properties = auth === 'basic' ? { user: { type: 'string' }, pass: { type: 'string', airbyte_secret: true } }
    : auth === 'none' ? {} : { token: { type: 'string', airbyte_secret: true } };
  return { version: '2.0.0', type: 'DeclarativeSource', check: { type: 'CheckStream', stream_names: ['items'] },
    spec: { type: 'Spec', connection_specification: { type: 'object', required: Object.keys(properties), properties } },
    streams: [{ type: 'DeclarativeStream', name: 'items', schema_loader: {
      type: 'InlineSchemaLoader', schema: { type: 'object', properties: { id: { type: 'integer' } } },
    }, retriever: { type: 'SimpleRetriever', requester: { type: 'HttpRequester', url_base: 'https://example.com',
      path: '/items', http_method: 'POST', ...(authenticator ? { authenticator } : {}),
      request_parameters: { active: true }, request_headers: { Accept: 'application/json' }, request_body_json: { query: { active: true } },
    }, ...(paginator ? { paginator } : {}), record_selector: { type: 'RecordSelector',
      extractor: { type: 'DpathExtractor', field_path: ['data', 'items'] } } } }] };
}

const option = (inject_into, field) => ({ type: 'RequestOption', inject_into,
  ...(Array.isArray(field) ? { field_path: field } : { field_name: field }) });

const cases = [
  ['bearer', { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 25,
    start_from_page: 1, inject_on_first_request: true }, page_size_option: option('header', 'X-Limit'),
    page_token_option: option('request_parameter', 'page') }],
  ['basic', { type: 'DefaultPaginator', pagination_strategy: { type: 'OffsetIncrement', page_size: 50,
    inject_on_first_request: false }, page_size_option: option('body_json', ['paging', 'limit']),
    page_token_option: option('body_json', ['paging', 'offset']) }],
  ['api_key', { type: 'DefaultPaginator', pagination_strategy: { type: 'CursorPagination', page_size: 20,
    cursor_value: '{{ response.next }}', stop_condition: '{{ not response.next }}' },
    page_size_option: option('request_parameter', 'limit'), page_token_option: option('header', 'X-Cursor') }],
  ['none', { type: 'DefaultPaginator', pagination_strategy: { type: 'CursorPagination', cursor_value: '{{ response.next }}' },
    page_token_option: { type: 'RequestPath' } }],
  ['none', undefined],
];

test('round trips supported manifests through the visual editor and preserves advanced YAML', async (t) => {
  const dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  const originals = new Map();
  const install = (name, value) => {
    originals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  };
  t.after(() => {
    window.close();
    for (const [name, descriptor] of originals) {
      if (descriptor) Object.defineProperty(globalThis, name, descriptor);
      else delete globalThis[name];
    }
  });
  window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  window.HTMLDialogElement.prototype.close = function () { this.open = false; this.dispatchEvent(new window.Event('close')); };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  const definitions = cases.map(([auth, paginator], index) => ({ id: String(index), name: `Source ${index}`, version: 1,
    manifest: manifest(auth, paginator) }));
  const advanced = { ...manifest('none'), definitions: { custom: { type: 'CustomComponent' } } };
  definitions.push({ id: 'advanced', name: 'Advanced', version: 1, manifest: advanced });
  const saved = [];
  let failFormat = false;
  install('fetch', async (input, init) => {
    const path = new URL(String(input), 'https://workbench.example').pathname;
    if (path.endsWith('/workspaces')) return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path.endsWith('/declarative_sources/format')) {
      if (failFormat) return Response.json({ message: 'Format unavailable' }, { status: 503 });
      return Response.json({ yaml: JSON.stringify(JSON.parse(init.body).manifest) });
    }
    if (path.endsWith('/declarative_sources/parse')) return Response.json(JSON.parse(JSON.parse(init.body).yaml));
    if (path.endsWith('/declarative_sources')) return Response.json({ data: definitions });
    const id = path.match(/\/declarative_sources\/([^/]+)$/u)?.[1];
    if (id) {
      const definition = definitions.find((entry) => entry.id === id);
      assert.ok(definition);
      if (init.method === 'PUT') {
        saved.push({ id, manifest: JSON.parse(init.body).manifest });
        return Response.json(definition);
      }
      return Response.json(definition);
    }
    if (['/sources', '/destinations', '/connections', '/jobs', '/tags'].some((suffix) => path.endsWith(suffix))) {
      return Response.json({ data: [] });
    }
    throw new Error('Unexpected request ' + path);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-page="sources"]').click();
  find('[data-action="manage-declarative-sources"]').click();
  await waitFor(() => window.document.querySelector('[data-action="edit-declarative-source"]'), 'definitions');
  for (const definition of definitions) {
    failFormat = definition.id === 'advanced';
    find(`[data-action="edit-declarative-source"][data-id="${definition.id}"]`).click();
    await waitFor(() => window.document.querySelector('[data-form="declarative-definition"]'), 'editor');
    const form = find('[data-form="declarative-definition"]');
    if (definition.id === 'advanced') {
      assert.equal(form.dataset.builderMode, 'yaml');
      assert.deepEqual(JSON.parse(find('[name="manifestYaml"]').value), advanced);
    } else {
      const [auth, paginator] = cases[Number(definition.id)];
      assert.equal(form.dataset.builderMode, 'visual');
      assert.equal(find('[data-builder-auth]').value, auth);
      assert.equal(find('[data-builder-pagination]').value, paginator?.pagination_strategy.type ?? 'none');
    }
    form.dispatchEvent(new window.Event('submit', { bubbles: true, cancelable: true }));
    await waitFor(() => saved.some((entry) => entry.id === definition.id), 'save ' + definition.id);
    assert.deepEqual(saved.at(-1).manifest, definition.manifest);
    await waitFor(() => window.document.querySelector(`[data-action="edit-declarative-source"][data-id="${definition.id}"]`), 'definitions');
  }
});
