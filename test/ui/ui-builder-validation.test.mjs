import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 5000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('keeps advanced manifests in YAML and validates visual builder inputs', async (t) => {
  const dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  const originals = new Map();
  const install = (name, value) => {
    originals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, configurable: true, writable: true });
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
  let formatted;
  install('fetch', async (input, init) => {
    const path = new URL(String(input), 'https://workbench.example').pathname;
    if (path.endsWith('/workspaces')) return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path.endsWith('/format')) {
      formatted = JSON.parse(init.body).manifest;
      return Response.json({ yaml: JSON.stringify(formatted) });
    }
    if (path.endsWith('/parse')) {
      try { return Response.json(JSON.parse(JSON.parse(init.body).yaml)); }
      catch { return Response.json({ message: 'Invalid YAML' }, { status: 400 }); }
    }
    if (['/sources', '/destinations', '/connections', '/jobs', '/tags', '/declarative_sources'].some((part) => path.endsWith(part))) {
      return Response.json({ data: [] });
    }
    throw new Error(`Unexpected request ${path}`);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, `Missing ${selector}`);
    return element;
  };
  const click = (selector) => find(selector).click();
  const change = (selector, value) => {
    const element = find(selector);
    element.value = value;
    element.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  click('[data-page="sources"]');
  click('[data-action="manage-declarative-sources"]');
  await waitFor(() => window.document.querySelector('[data-action="create-declarative-source"]'), 'definitions');
  click('[data-action="create-declarative-source"]');
  await waitFor(() => window.document.querySelector('[data-form="declarative-definition"]'), 'editor');
  const form = find('[data-form="declarative-definition"]');
  const error = find('[data-form-error]');
  const expectError = async (action, message) => {
    error.classList.add('hidden');
    click(action);
    await waitFor(() => !error.classList.contains('hidden'), message.source);
    assert.match(error.textContent, message);
  };
  const yaml = '[data-action="builder-yaml-mode"]';
  const visual = '[data-action="builder-visual-mode"]';
  const baseUrl = find('[name="builderBaseUrl"]');
  baseUrl.value = 'not a URL';
  await expectError(yaml, /valid API base URL/u);
  baseUrl.value = 'ftp://example.com';
  await expectError(yaml, /HTTP or HTTPS/u);
  baseUrl.value = 'https://api.example.com';
  const credential = find('[name="builderCredentialField"]');
  const originalCredential = credential.value;
  credential.value = 'invalid-field';
  await expectError(yaml, /simple name for the credential/u);
  credential.value = originalCredential;
  change('[data-builder-auth]', 'basic');
  const username = find('[name="builderUsernameField"]');
  const password = find('[name="builderPasswordField"]');
  const originalUsername = username.value, originalPassword = password.value;
  username.value = 'bad-name';
  await expectError(yaml, /simple names for the username and password/u);
  username.value = password.value;
  await expectError(yaml, /need different names/u);
  username.value = originalUsername;
  password.value = originalPassword;
  change('[data-builder-auth]', 'api_key');
  const header = find('[name="builderRequestField"]');
  const originalHeader = header.value;
  header.value = 'invalid header';
  await expectError(yaml, /valid API key header/u);
  header.value = originalHeader;
  change('[data-builder-auth]', 'bearer');
  const streamName = find('[name="builderStreamName"]');
  const originalName = streamName.value;
  streamName.value = '';
  await expectError(yaml, /each stream a name/u);
  streamName.value = originalName;
  click('[data-action="builder-add-stream"]');
  const streamRows = [...window.document.querySelectorAll('[data-builder-stream-row]')];
  find('[name="builderStreamName"]').value = streamRows[1].querySelector('[name="builderStreamName"]').value;
  await expectError(yaml, /used more than once/u);
  streamName.value = originalName;
  streamRows[1].querySelector('[data-action="builder-remove-stream"]').click();
  const endpoint = find('[name="builderStreamPath"]');
  const originalEndpoint = endpoint.value;
  endpoint.value = '';
  await expectError(yaml, /endpoint path/u);
  endpoint.value = originalEndpoint;
  const schema = find('[name="builderSchemaJson"]');
  const oldSchema = schema.value;
  schema.value = '{';
  await expectError(yaml, /invalid JSON/u);
  schema.value = '[]';
  await expectError(yaml, /must be a JSON object/u);
  schema.value = oldSchema;
  const parameters = find('[name="builderRequestParameters"]');
  parameters.value = '{"filter":{}}';
  await expectError(yaml, /scalar or an array/u);
  parameters.value = '{}';
  change('[data-builder-pagination]', 'PageIncrement');
  const pageSize = find('[name="builderPageSize"]');
  pageSize.value = '0';
  await expectError(yaml, /positive whole number/u);
  pageSize.value = '10';
  const startPage = find('[name="builderStartFromPage"]');
  startPage.value = '-1';
  await expectError(yaml, /non-negative whole number/u);
  startPage.value = '0';
  change('[data-builder-page-size-injection]', 'body_json');
  find('[name="builderPageSizeFieldName"]').value = '';
  const sizePath = find('[name="builderPageSizeFieldPath"]');
  sizePath.value = 'pagination..limit';
  await expectError(yaml, /non-empty dot-separated/u);
  change('[data-builder-page-size-injection]', 'request_parameter');
  sizePath.value = 'pagination.limit';
  await expectError(yaml, /nested paths are available for JSON body/u);
  sizePath.value = '';
  find('[name="builderPageSizeFieldName"]').value = 'limit';
  change('[data-builder-pagination]', 'CursorPagination');
  find('[name="builderCursorValue"]').value = '';
  await expectError(yaml, /next page cursor expression/u);
  change('[data-builder-pagination]', 'none');
  change('[data-builder-request-body-kind]', 'json');
  await expectError(yaml, /POST, PUT, or DELETE/u);
  change('[data-builder-request-body-kind]', 'none');
  click(yaml);
  await waitFor(() => form.dataset.builderMode === 'yaml', 'YAML mode');
  const original = structuredClone(formatted);
  const editor = find('[name="manifestYaml"]');
  const mutations = [
    (m) => { delete m.version; }, (m) => { m.extra = true; }, (m) => { m.check.stream_names.push('extra'); },
    (m) => { m.spec.connection_specification.required = []; }, (m) => { m.streams[0].name = ' '; },
    (m) => { m.streams[0].schema_loader.type = 'JsonFileSchemaLoader'; },
    (m) => { m.streams[0].retriever.requester.url_base = 'ftp://example.com'; },
    (m) => { m.streams[0].retriever.requester.http_method = 'PATCH'; },
    (m) => { m.streams[0].retriever.requester.request_body_json = {}; m.streams[0].retriever.requester.request_body_data = {}; },
    (m) => { m.streams[0].retriever.requester.request_headers = { bad: 3 }; },
    (m) => { m.streams[0].retriever.record_selector.extractor.field_path = ['$.items']; },
    (m) => { m.streams[0].retriever.requester.authenticator.api_token = '{{ config.token }}'; },
    (m) => { m.streams[0].retriever.paginator = { type: 'DefaultPaginator', pagination_strategy: { type: 'Other' } }; },
    (m) => { m.streams[0].retriever.paginator = { type: 'DefaultPaginator', pagination_strategy: { type: 'PageIncrement', page_size: 0 } }; },
    (m) => { m.streams[0].retriever.paginator = { type: 'DefaultPaginator', pagination_strategy: { type: 'CursorPagination', cursor_value: '{{ next }}' }, page_token_option: { type: 'RequestOption', inject_into: 'body_json', field_path: ['bad.path'] } }; },
  ];
  for (const mutate of mutations) {
    const manifest = structuredClone(original);
    mutate(manifest);
    editor.value = JSON.stringify(manifest);
    await expectError(visual, /advanced components/u);
    assert.equal(form.dataset.builderMode, 'yaml');
    assert.deepEqual(JSON.parse(editor.value), manifest);
  }
  editor.value = '{';
  await expectError(visual, /Invalid YAML/u);
  editor.value = JSON.stringify(original);
  click(visual);
  await waitFor(() => form.dataset.builderMode === 'visual', 'restored visual mode');
  assert.equal(find('[data-builder-auth]').value, 'bearer');
});
