import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';
import { parse as parseYaml } from 'yaml';
import { startControlPlane } from '../../dist/control-plane/start.js';

async function waitFor(check, description) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(15);
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('workbench manages actors, connections, tags and settings through the control plane', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-workbench-test-'));
  const originalKey = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  let server;
  let dom;
  const globals = new Map();
  function install(name, value) {
    globals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  }
  t.after(async () => {
    dom?.window.close();
    for (const [name, descriptor] of globals) {
      if (descriptor) Object.defineProperty(globalThis, name, descriptor);
      else delete globalThis[name];
    }
    await server?.close();
    if (originalKey === undefined) delete process.env.AIRBYTE_SECRETS_KEY;
    else process.env.AIRBYTE_SECRETS_KEY = originalKey;
    await rm(directory, { recursive: true, force: true });
  });
  const sourcePath = join(directory, 'source.jsonl');
  const destinationPath = join(directory, 'destination.jsonl');
  await writeFile(sourcePath, '{"id":1,"name":"User01"}\n');
  server = await startControlPlane({
    port: 0, dataDirectory: directory, databasePath: ':memory:',
    apiAuthentication: false, connectorRegistryUrl: 'false',
  });
  const workspaceResponse = await fetch(server.url + '/workspaces', { method: 'POST',
    headers: { 'content-type': 'application/json' }, body: JSON.stringify({ name: 'Temporary workspace' }) });
  assert.equal(workspaceResponse.status, 200);
  const workspace = await workspaceResponse.json();
  dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  window.HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new window.Event('close'));
  };
  window.confirm = () => true;
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement',
    'HTMLInputElement', 'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement',
    'HTMLButtonElement', 'HTMLDetailsElement', 'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) {
    install(name, name === 'window' ? window : window[name]);
  }
  const nativeFetch = globalThis.fetch;
  const oauthCalls = [];
  const channels = [];
  let failConnectionUpdate = false;
  let failConnectionCreate = false;
  class TestChannel {
    constructor(name) { this.name = name; channels.push(this); }
    close() { this.closed = true; }
  }
  install('BroadcastChannel', TestChannel);
  install('fetch', (input, init) => {
    const path = String(input);
    const body = init?.body ? JSON.parse(init.body) : undefined;
    if (failConnectionCreate && path === '/api/public/v1/connections' && init?.method === 'POST') {
      failConnectionCreate = false;
      return Promise.resolve(Response.json({ message: 'Connection creation unavailable' }, { status: 503 }));
    }
    if (failConnectionUpdate && /^\/api\/public\/v1\/connections\/[^/]+$/u.test(path) && init?.method === 'PATCH' && body?.name) {
      failConnectionUpdate = false;
      return Promise.resolve(Response.json({ message: 'Connection update unavailable' }, { status: 503 }));
    }
    if (path.endsWith('/sources/initiateOAuth') || path.endsWith('/oauthCredentials')
      || (path.endsWith('/sources') && body?.secretId)) {
      oauthCalls.push({ path, body, method: init.method });
      return Promise.resolve(Response.json(path.endsWith('/sources/initiateOAuth')
        ? { redirect_url: 'https://provider.example/authorize' } : {}));
    }
    return nativeFetch(new URL(input, server.url), init);
  });
  const document = window.document;
  const find = (selector) => {
    const element = document.querySelector(selector);
    assert.ok(element, `Missing ${selector}`);
    return element;
  };
  const click = (selector) => find(selector).click();
  const change = (selector, value) => {
    const field = find(selector);
    field.value = value;
    field.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  const submit = (kind) => find(`[data-form="${kind}"]`).dispatchEvent(
    new window.Event('submit', { bubbles: true, cancelable: true }),
  );
  const contains = (selector, text) => document.querySelector(selector)?.textContent.includes(text);
  const modalReady = (kind) => document.querySelector(`[data-form="${kind}"]`) && find('#modal').open;
  const open = async (selector, kind) => {
    click(selector);
    await waitFor(() => modalReady(kind), kind);
  };
  const saved = async (name) => waitFor(() => !find('#modal').open && contains('#main-content', name), name);

  await import('../../dist/ui/app.js');
  await waitFor(() => contains('#api-indicator', 'Connected'), 'initial connection');
  assert.equal(find('#main-content h1').textContent, 'Welcome to Default Workspace');
  click('[data-page="sources"]');
  assert.equal(find('#main-content h1').textContent, 'Sources');
  await open('[data-action="create-actor"]', 'create-actor');
  for (const connector of ['builtin:clickhouse', 'builtin:kafka', 'builtin:snowflake', 'builtin:linear']) {
    change('[data-connector-choice]', connector);
    await waitFor(() => find('[data-form="create-actor"]').dataset.schemaLoading === 'false', connector);
    assert.ok(document.querySelector('[data-config-path]'), connector);
  }
  change('[data-connector-choice]', 'builtin:csv-file');
  assert.ok(contains('#actor-config-fields', 'CSV'));
  change('[data-connector-choice]', 'builtin:jsonl-file');
  find('[name="name"]').value = 'Input records';
  find('[data-config-json]').value = '{';
  submit('create-actor');
  await waitFor(() => contains('[data-form-error]', 'invalid'), 'invalid JSON message');
  find('[data-config-json]').value = JSON.stringify({ path: sourcePath, stream_name: 'customers' });
  submit('create-actor');
  await saved('Input records');
  click('[data-action="check-actor"]');
  await waitFor(() => contains('#toast-region', 'check succeeded'), 'source check');
  await open('[data-action="edit-actor"]', 'edit-actor');
  find('[name="name"]').value = 'Customer records';
  submit('edit-actor');
  await saved('Customer records');

  click('[data-page="destinations"]');
  await open('[data-action="create-actor"]', 'create-actor');
  find('[name="name"]').value = 'Output records';
  find('[data-config-json]').value = JSON.stringify({ path: destinationPath });
  submit('create-actor');
  await saved('Output records');
  click('[data-action="check-actor"]');
  await waitFor(() => contains('#toast-region', 'check succeeded'), 'destination check');

  click('[data-page="tags"]');
  await open('[data-action="create-tag"]', 'save-tag');
  find('[name="name"]').value = 'Customers';
  find('[name="color"]').value = '#2277aa';
  submit('save-tag');
  await saved('Customers');
  await open('[data-action="edit-tag"]', 'save-tag');
  find('[name="name"]').value = 'Customer data';
  submit('save-tag');
  await saved('Customer data');

  click('[data-page="connections"]');
  await open('[data-action="create-connection"]', 'create-connection');
  find('[name="name"]').value = 'Customer pipeline';
  change('[data-connection-schedule]', 'cron');
  assert.equal(find('[name="cronExpression"]').disabled, false);
  change('[data-connection-schedule]', 'manual');
  change('[data-namespace-definition]', 'custom_format');
  assert.equal(find('[name="namespaceFormat"]').disabled, false);
  change('[data-namespace-definition]', 'source');
  submit('create-connection');
  await waitFor(() => contains('[data-form-error]', 'Discover streams'), 'discovery required');
  click('[data-action="discover-streams"]');
  await waitFor(() => document.querySelector('[data-stream-selection]'), 'discovered stream');
  assert.match(find('#stream-results').textContent, /customers/);
  const selection = find('[data-stream-selection]');
  if (!selection.checked) selection.click();
  assert.equal(find('[data-form="create-connection"] [type="submit"]').disabled, false);
  selection.click();
  submit('create-connection');
  await waitFor(() => contains('[data-form-error]', 'Select at least one stream'), 'stream selection required');
  selection.click();
  failConnectionCreate = true;
  submit('create-connection');
  await waitFor(() => contains('[data-form-error]', 'Connection creation unavailable'), 'connection creation error');
  submit('create-connection');
  await saved('Customer pipeline');
  assert.equal(find('#main-content h1').textContent, 'Connections');
  await open('[data-action="edit-connection-tags"]', 'edit-connection-tags');
  find('[data-connection-tag-choice]').click();
  submit('edit-connection-tags');
  await saved('Customer pipeline');
  await waitFor(() => contains('#main-content', 'Customer data'), 'connection tag');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="edit-connection"]'), 'connection actions');
  await open('[data-action="edit-connection"]', 'edit-connection');
  click('[data-action="discover-streams"]');
  await waitFor(() => document.querySelector('[data-stream-selection]'), 'connection streams');
  find('[name="name"]').value = 'Updated pipeline';
  failConnectionUpdate = true;
  submit('edit-connection');
  await waitFor(() => contains('[data-form-error]', 'Connection update unavailable'), 'connection update error');
  submit('edit-connection');
  await saved('Updated pipeline');

  click('[data-page="tags"]');
  await waitFor(() => document.querySelector('[data-action="delete-tag"]'), 'tag actions');
  window.confirm = () => false;
  click('[data-action="delete-tag"]');
  assert.ok(contains('#main-content', 'Customer data'));
  window.confirm = () => true;
  click('[data-action="delete-tag"]');
  await waitFor(() => contains('#toast-region', 'Customer data deleted') && !document.querySelector('[data-action="delete-tag"]'),
    'tag deletion');
  const connections = await (await nativeFetch(new URL('/api/public/v1/connections?limit=100', server.url))).json();
  assert.deepEqual(connections.data.find((connection) => connection.name === 'Updated pipeline').tags, []);

  click('[data-page="connections"]');
  await waitFor(() => document.querySelector('[data-action="connection-menu"]'), 'connection menu after tag deletion');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="clear-connection"]'), 'connection menu');
  click('[data-action="clear-connection"]');
  await waitFor(() => modalReady('create-connection-job'), 'clear job form');
  const clearSelection = find('[data-job-stream]');
  clearSelection.click();
  assert.equal(find('[data-form="create-connection-job"] [type="submit"]').disabled, true);
  clearSelection.click();
  window.confirm = () => false;
  submit('create-connection-job');
  assert.equal(modalReady('create-connection-job'), true);
  window.confirm = () => true;
  submit('create-connection-job');
  await waitFor(() => contains('#toast-region', 'Clear job') && !find('#modal').open, 'clear submission');
  const deadline = Date.now() + 10000;
  let clearJob;
  while (Date.now() < deadline) {
    const response = await nativeFetch(new URL('/api/public/v1/jobs?limit=100', server.url));
    clearJob = (await response.json()).data.find((job) => job.jobType === 'clear');
    if (clearJob && !['pending', 'running', 'incomplete'].includes(clearJob.status)) break;
    await delay(30);
  }
  assert.equal(clearJob?.status, 'succeeded');
  click('[data-page="connections"]');
  await waitFor(() => document.querySelector('[data-action="connection-menu"]'), 'connections after clear');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="refresh-connection"]'), 'refresh menu');
  click('[data-action="refresh-connection"]');
  await waitFor(() => modalReady('create-connection-job'), 'refresh job form');
  click('[data-modal-close]');
  click('[data-action="sync-now"]');
  await waitFor(() => contains('#main-content', 'Updated pipeline') && !document.querySelector('.spinner'), 'sync start');
  const syncDeadline = Date.now() + 30000;
  let syncJob;
  while (Date.now() < syncDeadline) {
    const response = await nativeFetch(new URL('/api/public/v1/jobs?limit=100', server.url));
    syncJob = (await response.json()).data.find((job) => job.jobType === 'sync');
    if (syncJob && !['pending', 'running', 'incomplete'].includes(syncJob.status)) break;
    await delay(30);
  }
  assert.equal(syncJob?.status, 'succeeded');
  click('[data-page="jobs"]');
  await waitFor(() => document.querySelector('[data-action="job-details"]'), 'sync history');
  click('[data-action="job-details"]');
  await waitFor(() => contains('#modal', 'Attempts'), 'job details');
  click('[data-modal-close]');

  click('[data-page="sources"]');
  await waitFor(() => document.querySelector('[data-action="manage-declarative-sources"]'), 'source actions');
  click('[data-action="manage-declarative-sources"]');
  await waitFor(() => document.querySelector('[data-action="create-declarative-source"]'), 'definitions');
  await open('[data-action="create-declarative-source"]', 'declarative-definition');
  find('[name="name"]').value = 'Customer API';
  change('[data-builder-auth]', 'basic');
  assert.equal(find('[name="builderUsernameField"]').disabled, false);
  change('[data-builder-auth]', 'api_key');
  assert.equal(find('[name="builderRequestField"]').disabled, false);
  for (const auth of ['basic', 'api_key', 'none', 'bearer']) {
    change('[data-builder-auth]', auth);
    click('[data-action="builder-yaml-mode"]');
    await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'yaml', auth + ' YAML');
    click('[data-action="builder-visual-mode"]');
    await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'visual', auth + ' visual');
    assert.equal(find('[data-builder-auth]').value, auth);
  }
  change('[data-builder-auth]', 'bearer');
  click('[data-action="builder-add-stream"]');
  assert.equal(document.querySelectorAll('[data-builder-stream-row]').length, 2);
  document.querySelectorAll('[data-action="builder-remove-stream"]')[1].click();
  assert.equal(document.querySelectorAll('[data-builder-stream-row]').length, 1);
  change('[name="builderStreamMethod"]', 'POST');
  change('[data-builder-request-body-kind]', 'json');
  find('[name="builderRequestBodyJson"]').value = '{"filter":"active"}';
  find('[name="builderRequestParameters"]').value = '{"region":"eu"}';
  find('[name="builderRequestHeaders"]').value = '{"X-Region":"eu"}';
  change('[data-builder-pagination]', 'PageIncrement');
  assert.equal(find('[name="builderPageTokenFieldName"]').value, 'page');
  find('[name="builderPageSize"]').value = '25';
  find('[name="builderStartFromPage"]').value = '1';
  find('[name="builderInjectOnFirstRequest"]').checked = true;
  click('[data-action="builder-yaml-mode"]');
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'yaml'
    || !find('[data-form="declarative-definition"] [data-form-error]').classList.contains('hidden'), 'YAML response');
  assert.equal(find('[data-form="declarative-definition"] [data-form-error]').classList.contains('hidden'), true,
    find('[data-form="declarative-definition"] [data-form-error]').textContent);
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'yaml', 'YAML mode');
  assert.match(find('[name="manifestYaml"]').value, /DeclarativeSource/u);
  click('[data-action="builder-visual-mode"]');
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'visual', 'visual mode');
  assert.equal(find('[data-builder-pagination]').value, 'PageIncrement');
  assert.equal(find('[name="builderPageSize"]').value, '25');
  assert.equal(find('[name="builderStartFromPage"]').value, '1');
  assert.equal(find('[name="builderInjectOnFirstRequest"]').checked, true);
  assert.deepEqual(JSON.parse(find('[name="builderRequestBodyJson"]').value), { filter: 'active' });
  change('[data-builder-pagination]', 'CursorPagination');
  change('[data-builder-page-size-injection]', 'body_json');
  find('[name="builderPageSizeFieldName"]').value = '';
  find('[name="builderPageSizeFieldPath"]').value = 'pagination.limit';
  change('[data-builder-page-token-injection]', 'body_json');
  find('[name="builderPageTokenFieldName"]').value = '';
  find('[name="builderPageTokenFieldPath"]').value = 'pagination.cursor';
  find('[name="builderCursorValue"]').value = '{{ response.next_cursor }}';
  find('[name="builderStopCondition"]').value = '{{ response.has_more is false }}';
  click('[data-action="builder-yaml-mode"]');
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'yaml', 'cursor YAML mode');
  click('[data-action="builder-visual-mode"]');
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'visual', 'cursor visual mode');
  assert.equal(find('[data-builder-pagination]').value, 'CursorPagination');
  assert.equal(find('[name="builderPageSizeFieldPath"]').value, 'pagination.limit');
  assert.equal(find('[name="builderPageTokenFieldPath"]').value, 'pagination.cursor');
  assert.equal(find('[name="builderStopCondition"]').value, '{{ response.has_more is false }}');
  submit('declarative-definition');
  await waitFor(() => document.querySelector('[data-action="edit-declarative-source"]'), 'created definition');
  click('[data-action="edit-declarative-source"]');
  await waitFor(() => modalReady('declarative-definition'), 'edit definition');
  assert.equal(find('[name="name"]').value, 'Customer API');
  click('[data-action="builder-yaml-mode"]');
  await waitFor(() => find('[data-form="declarative-definition"]').dataset.builderMode === 'yaml', 'edit YAML');
  const advanced = parseYaml(find('[name="manifestYaml"]').value);
  advanced.streams[0].retriever.requester.use_cache = true;
  find('[name="manifestYaml"]').value = JSON.stringify(advanced);
  click('[data-action="builder-visual-mode"]');
  await waitFor(() => !find('[data-form="declarative-definition"] [data-form-error]').classList.contains('hidden'),
    'advanced manifest message');
  assert.match(find('[data-form="declarative-definition"] [data-form-error]').textContent, /advanced components/u);
  submit('declarative-definition');
  await waitFor(() => document.querySelector('[data-action="edit-declarative-source"]'), 'updated definition');
  click('[data-action="edit-declarative-source"]');
  await waitFor(() => modalReady('declarative-definition'), 'advanced definition');
  assert.equal(find('[data-form="declarative-definition"]').dataset.builderMode, 'yaml');
  click('[data-modal-close]');
  click('[data-action="manage-declarative-sources"]');
  await waitFor(() => document.querySelector('[data-action="delete-declarative-source"]'), 'definition list');
  click('[data-action="delete-declarative-source"]');
  await waitFor(() => contains('#modal', 'No declarative sources yet'), 'deleted definition');
  click('[data-modal-close]');

  click('[data-page="settings"]');
  await waitFor(() => document.querySelector('#main-content h1'), 'settings after workspace refresh');
  assert.equal(find('#main-content h1').textContent, 'Settings');
  assert.ok(document.querySelector('[data-form="save-notifications"]'));
  find('[name="success-url"]').value = 'https://example.com/airbyte-events';
  submit('save-notifications');
  await waitFor(() => contains('#toast-region', 'settings saved'), 'saved notification settings');
  assert.equal(find('[name="success-url"]').value, 'https://example.com/airbyte-events');
  await waitFor(() => [...find('#workspace-select').options].some((option) => option.value === workspace.workspaceId),
    'additional workspace');
  change('#workspace-select', workspace.workspaceId);
  await waitFor(() => !find('#delete-workspace-button').disabled, 'selected workspace');
  click('[data-action="delete-workspace"]');
  await waitFor(() => document.querySelector('[data-action="confirm-delete-workspace"]'), 'workspace confirmation');
  click('[data-action="confirm-delete-workspace"]');
  await waitFor(() => contains('#toast-region', 'Temporary workspace deleted'), 'workspace deletion');
  await waitFor(() => ![...find('#workspace-select').options].some((option) => option.value === workspace.workspaceId),
    'remaining workspace');
  await waitFor(() => document.querySelector('#main-content h1'), 'remaining workspace data');
  click('[data-page="jobs"]');
  assert.match(find('#main-content h1').textContent, /Sync history/i);
  click('[data-page="catalog"]');
  await waitFor(() => contains('#main-content', 'No connectors found'), 'catalog results');
  click('[data-page="overview"]');
  assert.equal(find('#main-content h1').textContent, 'Welcome to Default Workspace');

  click('[data-page="sources"]');
  await open('[data-action="create-actor"]', 'create-actor');
  change('[data-connector-choice]', 'builtin:linear');
  await waitFor(() => find('[data-form="create-actor"]').dataset.schemaLoading === 'false', 'OAuth specification');
  assert.ok(document.querySelector('[data-oauthserver-path]'));
  find('[name="name"]').value = 'Linear account';
  window.open = () => null;
  submit('create-actor');
  await waitFor(() => !find('[data-form-error]').classList.contains('hidden'), 'blocked OAuth popup');
  assert.match(find('[data-form-error]').textContent, /popup/u);
  const popup = { closed: false, opener: window, location: { href: 'about:blank' },
    close() { this.closed = true; } };
  window.open = () => popup;
  const serverFields = [...document.querySelectorAll('[data-oauthserver-path]')];
  for (const field of serverFields) field.value = 'fixture-credential';
  submit('create-actor');
  await waitFor(() => popup.location.href.startsWith('https://provider.example/'), 'OAuth redirect');
  assert.equal(popup.opener, null);
  assert.equal(find('[name="name"]').disabled, true);
  const channel = channels.at(-1);
  assert.match(channel.name, /^airbyte-source-oauth:/);
  channel.onmessage({ data: { type: 'unrelated' } });
  assert.equal(channel.closed, undefined);
  channel.onmessage({ data: { type: 'airbyte-source-oauth-result', secretId: 'fixture-secret' } });
  await waitFor(() => !find('#modal').open, 'OAuth save');
  assert.equal(channel.closed, true);
  assert.equal(popup.closed, true);
  assert.ok(oauthCalls.some((call) => call.path.endsWith('/oauthCredentials') && call.method === 'PUT'));
  assert.equal(oauthCalls.at(-1).body.secretId, 'fixture-secret');
  assert.equal(oauthCalls.at(-1).body.sourceType, 'linear');

  click('[data-page="overview"]');
  await waitFor(() => document.querySelector('[data-action="open-catalog"]'), 'overview actions');
  click('[data-action="open-catalog"]');
  await waitFor(() => document.querySelector('[data-action="catalog-role"][data-role="destination"]'), 'connector catalog');
  click('[data-action="catalog-role"][data-role="destination"]');
  await waitFor(() => find('[data-action="catalog-role"][data-role="destination"]').classList.contains('active'), 'destination catalog');
  click('[data-page="jobs"]');
  await waitFor(() => document.querySelector('[data-action="refresh-data"]'), 'job refresh action');
  click('[data-action="refresh-data"]');
  click('[data-page="connections"]');
  await waitFor(() => document.querySelector('[data-action="connection-menu"]'), 'connection menu');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="toggle-connection"]'), 'connection status action');
  click('[data-action="toggle-connection"]');
  await waitFor(() => contains('#toast-region', 'Connection paused.'), 'paused connection');
  await waitFor(() => document.querySelector('[data-action="connection-menu"]'), 'paused connection menu');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="toggle-connection"][data-status="active"]'), 'activation action');
  click('[data-action="toggle-connection"]');
  await waitFor(() => contains('#toast-region', 'Connection activated.'), 'activated connection');
  await waitFor(() => document.querySelector('[data-action="connection-menu"]'), 'active connection menu');
  click('[data-action="connection-menu"]');
  await waitFor(() => document.querySelector('[data-action="delete-connection"]'), 'delete connection action');
  window.confirm = () => false;
  click('[data-action="delete-connection"]');
  assert.equal(find('#modal').open, true);
  window.confirm = () => true;
  click('[data-action="delete-connection"]');
  await waitFor(() => contains('#toast-region', 'Connection retired.'), 'connection deletion');
  for (const [page, role] of [['sources', 'Source'], ['destinations', 'Destination']]) {
    click('[data-page="' + page + '"]');
    await waitFor(() => document.querySelector('[data-action="delete-actor"]'), page + ' actions');
    click('[data-action="delete-actor"]');
    await waitFor(() => contains('#toast-region', role + ' retired.'), role + ' deletion');
  }
});
