import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 2500;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(10);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('retries the workspace list and data after connection failures', async (t) => {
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
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  let workspaceCalls = 0, sourceCalls = 0;
  install('fetch', async (input) => {
    const path = new URL(String(input), 'https://workbench.example').pathname.slice('/api/public/v1'.length);
    if (path === '/workspaces') {
      if (++workspaceCalls === 1) return Response.json({ message: '<offline>' }, { status: 503 });
      return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    }
    if (path === '/sources' && ++sourceCalls === 1) {
      return Response.json({ message: '<workspace unavailable>' }, { status: 503 });
    }
    if (['/sources', '/destinations', '/connections', '/jobs', '/tags'].includes(path)) return Response.json({ data: [] });
    throw new Error('Unexpected request ' + path);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  const errorPage = (message) => window.document.querySelector('#main-content')?.textContent.includes(message);
  await import('../../dist/ui/app.js');
  await waitFor(() => errorPage('<offline>'), 'startup error');
  assert.equal(find('#main-content').querySelector('offline'), null);
  find('[data-action="refresh-data"]').click();
  await waitFor(() => errorPage('<workspace unavailable>'), 'workspace data error');
  find('[data-action="refresh-data"]').click();
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'recovery');
  assert.equal(workspaceCalls, 3);
  assert.equal(sourceCalls, 2);
  assert.equal(find('#main-content h1').textContent, 'Welcome to Workspace');
});
