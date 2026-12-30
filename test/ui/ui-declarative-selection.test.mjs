import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('declarative connector selection handles stale responses, schemas and errors', async (t) => {
  const dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  const originals = new Map();
  function install(name, value) {
    originals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  }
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

  const definitions = ['slow', 'schema', 'fallback', 'error'].map((id) => ({ id, name: id, version: 1 }));
  let releaseSlow;
  let slowRequested = false;
  const slow = new Promise((resolve) => { releaseSlow = resolve; });
  const schema = { type: 'object', properties: { account: { type: 'string', title: 'Account' } } };
  install('fetch', async (input) => {
    const path = new URL(String(input), 'https://workbench.example').pathname;
    if (path.endsWith('/workspaces')) return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path.endsWith('/definitions/declarative_sources')) return Response.json({ data: definitions });
    if (path.endsWith('/declarative_sources/slow')) { slowRequested = true; return slow; }
    if (path.endsWith('/declarative_sources/schema')) return Response.json({ ...definitions[1], manifest: { spec: { connectionSpecification: schema } } });
    if (path.endsWith('/declarative_sources/fallback')) return Response.json({ ...definitions[2], manifest: { spec: {} } });
    if (path.endsWith('/declarative_sources/error')) return Response.json({ message: 'Definition unavailable' }, { status: 503 });
    if (['/sources', '/destinations', '/connections', '/jobs', '/tags', '/connector_catalog'].some((end) => path.endsWith(end))) {
      return Response.json({ data: [] });
    }
    throw new Error('Unexpected request ' + path);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  const choose = (value) => {
    const selection = find('[data-connector-choice]');
    selection.value = 'declarative:' + value;
    selection.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-page="sources"]').click();
  find('[data-action="create-actor"]').click();
  await waitFor(() => window.document.querySelector('[data-connector-choice]'), 'connector choices');
  const form = find('[data-form="create-actor"]');
  const fields = find('#actor-config-fields');
  choose('slow');
  await waitFor(() => slowRequested, 'slow request');
  choose('schema');
  await waitFor(() => form.dataset.schemaLoading === 'false', 'schema');
  assert.match(fields.textContent, /Account/u);
  releaseSlow(Response.json({ ...definitions[0], manifest: { spec: {} } }));
  await delay(20);
  assert.match(fields.textContent, /Account/u);
  choose('fallback');
  await waitFor(() => form.dataset.schemaLoading === 'false', 'fallback');
  assert.ok(fields.querySelector('[data-config-json]'));
  choose('error');
  await waitFor(() => form.dataset.schemaLoading === 'false', 'error');
  assert.match(fields.textContent, /Definition unavailable/u);
  assert.equal(form.querySelector('[type="submit"]').disabled, true);
});
