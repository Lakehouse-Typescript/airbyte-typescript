import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 8000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('creates a workspace, manages connectors and manages API credentials', async (t) => {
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
  window.HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new window.Event('close'));
  };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  const channels = [], calls = [];
  class Channel {
    constructor(name) { this.name = name; channels.push(this); }
    close() { this.closed = true; }
  }
  install('BroadcastChannel', Channel);
  let popupAllowed = false;
  const popups = [];
  window.open = () => {
    if (!popupAllowed) return null;
    const popup = { location: { href: 'about:blank' }, closed: false, close() { this.closed = true; } };
    popups.push(popup);
    return popup;
  };
  const workspaces = [], sources = [], applications = [];
  let failApplication = true;
  window.confirm = () => true;
  const plainSpec = { connectionSpecification: { type: 'object', properties: {
    enabled: { type: 'boolean', default: true }, mode: { type: 'string', enum: ['full', 'incremental'] },
    count: { type: 'integer' }, details: { type: 'object', properties: { items: { type: 'array' } } },
  } } };
  const oauthSpec = {
    connectionSpecification: { type: 'object', properties: { region: { type: 'string' } } },
    advanced_auth: { auth_flow_type: 'oauth2.0', oauth_config_specification: {
      oauth_connector_input_specification: { consent_url: 'https://provider.example/consent', access_token_url: 'https://provider.example/token' },
      oauth_user_input_from_connector_config_specification: { type: 'object', required: ['tenant'], properties: { tenant: { type: 'string' } } },
      complete_oauth_server_input_specification: { type: 'object', required: ['client_id', 'client_secret'], properties: {
        client_id: { type: 'string' }, client_secret: { type: 'string', airbyte_secret: true },
      } },
    } },
  };
  let finishSlow, failWorkspace = true;
  install('fetch', async (input, init = {}) => {
    const path = new URL(String(input), 'https://workbench.example').pathname;
    const body = init.body ? JSON.parse(init.body) : undefined;
    const method = init.method ?? 'GET';
    calls.push({ path, method, body });
    if (path.endsWith('/workspaces')) {
      if (method === 'GET') return Response.json({ data: workspaces });
      if (failWorkspace) { failWorkspace = false; return Response.json({ message: 'Workspace unavailable' }, { status: 503 }); }
      const workspace = { workspaceId: 'workspace', name: body.name };
      workspaces.push(workspace);
      return Response.json(workspace);
    }
    if (path.endsWith('/applications/token')) {
      assert.equal(body.client_id, 'client');
      assert.equal(body.client_secret, 'secret');
      return Response.json({ access_token: 'access', expires_in: 3600 });
    }
    if (path.endsWith('/applications')) {
      if (method === 'GET') return Response.json({ data: applications });
      if (failApplication) { failApplication = false; return Response.json({ message: 'Application unavailable' }, { status: 503 }); }
      const application = { id: 'application', name: body.name, clientId: 'client', clientSecret: 'secret' };
      applications.push(application);
      return Response.json(application);
    }
    if (path.endsWith('/applications/application') && method === 'DELETE') {
      return Response.json(applications.pop());
    }
    if (path.endsWith('/source_specifications/clickhouse')) {
      return new Promise((resolve) => { finishSlow = () => resolve(Response.json(plainSpec)); });
    }
    if (path.endsWith('/source_specifications/kafka')) return Response.json(plainSpec);
    if (path.endsWith('/source_specifications/linear') || path.endsWith('/sources/source-2/spec')) return Response.json(oauthSpec);
    if (path.endsWith('/sources/source-1/spec')) return Response.json(plainSpec);
    if (path.endsWith('/source_specifications/snowflake')) return Response.json({ message: 'Specification unavailable' }, { status: 503 });
    if (path.endsWith('/oauthCredentials')) return Response.json({});
    if (path.endsWith('/sources/initiateOAuth')) return Response.json({ redirect_url: 'https://provider.example/authorize' });
    if (/\/sources\/source-[12]$/u.test(path) && method === 'PATCH') {
      const source = sources.find((item) => path.endsWith('/' + item.sourceId));
      Object.assign(source, body);
      return Response.json(source);
    }
    if (path.endsWith('/sources')) {
      if (method === 'GET') return Response.json({ data: sources });
      const source = { sourceId: 'source-' + (sources.length + 1), sourceType: body.sourceType, workspaceId: 'workspace', ...body };
      sources.push(source);
      return Response.json(source);
    }
    if (['/destinations', '/connections', '/jobs', '/tags', '/connector_catalog', '/definitions/declarative_sources'].some((end) => path.endsWith(end))) {
      return Response.json({ data: [] });
    }
    throw new Error(`Unexpected request ${method} ${path}`);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, `Missing ${selector}`);
    return element;
  };
  const change = (value) => {
    const element = find('[data-connector-choice]');
    element.value = value;
    element.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  const submit = (kind) => find(`[data-form="${kind}"]`).dispatchEvent(new window.Event('submit', { bubbles: true, cancelable: true }));
  const field = (prefix, path) => [...window.document.querySelectorAll(`[data-${prefix}-path]`)]
    .find((element) => element.dataset[prefix + 'Path'] === JSON.stringify(path));
  const errorContains = (message) => window.document.querySelector('[data-form-error]')?.textContent.includes(message);
  const loaded = () => find('[data-form="create-actor"]').dataset.schemaLoading === 'false';

  await import('../../dist/ui/app.js');
  await waitFor(() => window.document.querySelector('[data-form="create-workspace"]'), 'workspace onboarding');
  find('[name="name"]').value = 'Analytics';
  submit('create-workspace');
  await waitFor(() => window.document.querySelector('#toast-region')?.textContent.includes('Workspace unavailable'), 'workspace error');
  submit('create-workspace');
  await waitFor(() => window.document.querySelector('#main-content h1')?.textContent.includes('Analytics'), 'workspace creation');
  find('[data-page="sources"]').click();
  find('[data-action="create-actor"]').click();
  await waitFor(() => window.document.querySelector('[data-form="create-actor"]'), 'source editor');
  change('builtin:clickhouse');
  await waitFor(() => finishSlow, 'slow specification request');
  assert.equal(find('[data-form="create-actor"] [type="submit"]').disabled, true);
  change('builtin:kafka');
  await waitFor(loaded, 'Kafka specification');
  finishSlow();
  await delay(20);
  assert.equal(find('[data-connector-choice]').value, 'builtin:kafka');
  change('builtin:snowflake');
  await waitFor(() => window.document.querySelector('#actor-config-fields')?.textContent.includes('Specification unavailable'), 'specification error');
  assert.equal(find('[data-form="create-actor"] [type="submit"]').disabled, true);
  change('builtin:kafka');
  await waitFor(loaded, 'recovered specification');
  find('[name="name"]').value = 'Events';
  field('config', ['count']).value = '9007199254740993';
  submit('create-actor');
  await waitFor(() => errorContains('valid integer'), 'integer precision error');
  field('config', ['count']).value = '42';
  field('config', ['details', 'items']).value = '{';
  submit('create-actor');
  await waitFor(() => errorContains('valid JSON'), 'nested JSON error');
  field('config', ['details', 'items']).value = '["a","b"]';
  submit('create-actor');
  await waitFor(() => sources.length === 1 && !find('#modal').open, 'source creation');
  assert.deepEqual(sources[0].configuration, { enabled: true, mode: 'full', count: 42, details: { items: ['a', 'b'] } });

  find('[data-action="create-actor"]').click();
  await waitFor(() => window.document.querySelector('[data-form="create-actor"]'), 'OAuth source editor');
  change('builtin:linear');
  await waitFor(loaded, 'OAuth specification');
  find('[name="name"]').value = 'Issues';
  submit('create-actor');
  await waitFor(() => errorContains('tenant'), 'required OAuth input');
  field('oauth', ['tenant']).value = 'acme';
  field('oauthserver', ['client_id']).value = 'client';
  submit('create-actor');
  await waitFor(() => errorContains('client_secret'), 'required application credentials');
  field('oauthserver', ['client_secret']).value = 'secret';
  submit('create-actor');
  await waitFor(() => errorContains('Allow a popup'), 'blocked popup');
  popupAllowed = true;
  submit('create-actor');
  await waitFor(() => popups[0]?.location.href === 'https://provider.example/authorize', 'authorization redirect');
  assert.equal(calls.findLast((call) => call.path.endsWith('/oauthCredentials')).body.configuration.client_secret, 'secret');
  channels[0].onmessage({ data: { type: 'airbyte-source-oauth-result', error: 'access_denied' } });
  await waitFor(() => errorContains('access_denied'), 'provider denial');
  assert.equal(popups[0].closed, true);
  assert.equal(channels[0].closed, true);
  submit('create-actor');
  await waitFor(() => popups[1]?.location.href === 'https://provider.example/authorize', 'second authorization');
  channels[1].onmessage({ data: { type: 'airbyte-source-oauth-result', secretId: 'secret-id' } });
  await waitFor(() => sources.length === 2 && !find('#modal').open, 'authorized source creation');
  assert.equal(sources[1].secretId, 'secret-id');

  const edit = [...window.document.querySelectorAll('[data-action="edit-actor"]')].find((button) => button.dataset.id === 'source-2');
  edit.click();
  await waitFor(() => window.document.querySelector('[data-form="edit-actor"]'), 'edit source');
  field('oauth', ['tenant']).value = 'acme';
  find('[data-reauthorize-actor]').click();
  await waitFor(() => popups[2]?.location.href === 'https://provider.example/authorize', 'reauthorization');
  channels[2].onmessage({ data: { type: 'airbyte-source-oauth-result', secretId: 'new-secret' } });
  await waitFor(() => sources[1].secretId === 'new-secret' && !find('#modal').open, 'authorized source update');
  assert.equal(calls.findLast((call) => call.method === 'PATCH').body.secretId, 'new-secret');

  [...window.document.querySelectorAll('[data-action="edit-actor"]')].find((button) => button.dataset.id === 'source-1').click();
  await waitFor(() => window.document.querySelector('[data-form="edit-actor"]'), 'plain source editor');
  find('[name="name"]').value = 'Updated events';
  field('config', ['count']).value = '7';
  submit('edit-actor');
  await waitFor(() => sources[0].name === 'Updated events' && !find('#modal').open, 'source update');
  assert.equal(sources[0].configuration.count, 7);

  find('[data-page="overview"]').click();
  find('[data-action="manage-api-application"]').click();
  await waitFor(() => window.document.querySelector('[data-form="create-application"]'), 'API application editor');
  find('[name="name"]').value = 'Operations';
  submit('create-application');
  await waitFor(() => errorContains('Application unavailable'), 'application error');
  submit('create-application');
  await waitFor(() => window.document.querySelector('#application-client-id'), 'application credentials');
  assert.equal(find('#application-client-id').value, 'client');
  assert.equal(find('#application-client-secret').value, 'secret');
  find('[data-modal-close]').click();
  find('[data-action="manage-api-application"]').click();
  await waitFor(() => window.document.querySelector('#application-client-id'), 'saved application details');
  window.confirm = () => false;
  find('[data-action="delete-api-application"]').click();
  assert.equal(applications.length, 1);
  window.confirm = () => true;
  find('[data-action="delete-api-application"]').click();
  await waitFor(() => window.document.querySelector('[data-form="create-application"]'), 'application deletion');
  assert.equal(applications.length, 0);
});
