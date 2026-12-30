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
  assert.fail('Timed out waiting for ' + description);
}

test('action failures show feedback and expired sessions return to sign in', async (t) => {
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
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  let checks = 0;
  install('fetch', async (input) => {
    const path = new URL(String(input), 'https://workbench.example').pathname.slice('/api/public/v1'.length);
    if (path === '/workspaces') return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path === '/sources') return Response.json({ data: [{ sourceId: 'source', name: 'Source', sourceType: 'fixture' }] });
    if (['/destinations', '/connections', '/jobs', '/tags'].includes(path)) return Response.json({ data: [] });
    if (path === '/sources/source/check') {
      checks++;
      if (checks === 1) return Response.json({ message: '<service unavailable>' }, { status: 503 });
      if (checks === 2) return new Response('{"status":"SUCCEEDED","count":9007199254740993}');
      return Response.json({ message: 'Session expired' }, { status: 401 });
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
  const check = () => find('[data-action="check-actor"]').click();
  check();
  await waitFor(() => find('#toast-region').textContent.includes('<service unavailable>'), 'service error');
  assert.equal(find('#toast-region').querySelector('service'), null);
  check();
  await waitFor(() => find('#toast-region').textContent.includes('lose precision'), 'precision error');
  check();
  await waitFor(() => window.document.querySelector('[data-form="login"]'), 'sign in');
  assert.match(find('#main-content').textContent, /Sign in to continue/u);
  assert.equal(checks, 3);
});
