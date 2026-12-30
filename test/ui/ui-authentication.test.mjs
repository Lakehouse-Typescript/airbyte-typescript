import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';
import { startControlPlane } from '../../dist/control-plane/start.js';

async function waitFor(check, description) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(15);
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('workbench creates an application, refreshes access and signs in again', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airbyte-ui-auth-'));
  const originalKey = process.env.AIRBYTE_SECRETS_KEY;
  process.env.AIRBYTE_SECRETS_KEY = randomBytes(32).toString('hex');
  const globals = new Map();
  const nativeNow = Date.now;
  let server;
  let dom;
  function install(name, value) {
    globals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  }
  t.after(async () => {
    Date.now = nativeNow;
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
  server = await startControlPlane({ port: 0, dataDirectory: directory, databasePath: ':memory:',
    connectorRegistryUrl: 'false' });
  dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  window.HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new window.Event('close'));
  };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement',
    'HTMLInputElement', 'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement',
    'HTMLButtonElement', 'HTMLDetailsElement', 'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) {
    install(name, name === 'window' ? window : window[name]);
  }
  const nativeFetch = globalThis.fetch;
  let tokenRequests = 0;
  let holdSources = false;
  let releaseSources;
  let sourcesFinished = false;
  install('fetch', async (input, init) => {
    let held = false;
    if (holdSources && String(input).includes('/sources?')) {
      holdSources = false;
      held = true;
      await new Promise((resolve) => { releaseSources = resolve; });
    }
    const response = await nativeFetch(new URL(input, server.url), init);
    if (held) {
      assert.equal(response.status, 200);
      sourcesFinished = true;
    }
    if (String(input).endsWith('/applications/token')) {
      tokenRequests++;
      if (response.ok) return Response.json({ ...await response.json(), expires_in: 16 });
    }
    return response;
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, `Missing ${selector}`);
    return element;
  };
  const submit = (name) => find(`[data-form="${name}"]`).dispatchEvent(
    new window.Event('submit', { bubbles: true, cancelable: true }),
  );
  const has = (selector) => Boolean(window.document.querySelector(selector));
  const connected = () => find('#api-indicator').textContent.includes('Connected');

  await import('../../dist/ui/app.js');
  await waitFor(() => has('[data-form="create-application"]'), 'application setup');
  find('[name="name"]').value = ' ';
  submit('create-application');
  await waitFor(() => !find('[data-form-error]').classList.contains('hidden'), 'validation message');
  find('[name="name"]').value = 'Operations';
  submit('create-application');
  await waitFor(() => connected() && has('#application-client-secret'), 'created application');
  const clientId = find('#application-client-id').value;
  const clientSecret = find('#application-client-secret').value;
  assert.ok(clientId && clientSecret);
  assert.equal(tokenRequests, 1);
  find('[data-modal-close]').click();

  Date.now = () => nativeNow() + 2000;
  find('[data-page="jobs"]').click();
  find('[data-action="refresh-data"]').click();
  await waitFor(() => tokenRequests >= 2 && connected()
    && window.document.querySelector('#main-content h1')?.textContent === 'Sync history', 'token refresh');
  holdSources = true;
  find('[data-action="refresh-data"]').click();
  await waitFor(() => releaseSources !== undefined, 'pending workspace request');
  find('#logout-button').click();
  await waitFor(() => has('[data-form="login"]'), 'login after logout');
  releaseSources();
  await waitFor(() => sourcesFinished, 'completed workspace request');
  await delay(100);
  assert.equal(has('[data-form="login"]'), true, 'a pending refresh must not replace the login form');
  find('[name="clientId"]').value = clientId;
  find('[name="clientSecret"]').value = 'incorrect';
  submit('login');
  await waitFor(() => !find('[data-form-error]').classList.contains('hidden'), 'invalid credentials');
  find('[name="clientSecret"]').value = clientSecret;
  submit('login');
  await waitFor(() => connected() && !has('[data-form="login"]'), 'successful sign in');
  assert.equal(find('#logout-button').classList.contains('hidden'), false);
});
