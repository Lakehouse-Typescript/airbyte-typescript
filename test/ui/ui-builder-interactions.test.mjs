import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(15);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('builder fields react to edits and connector search uses the latest input', async (t) => {
  const dom = new JSDOM(await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8'), {
    url: 'https://workbench.example/', pretendToBeVisual: true,
  });
  const { window } = dom;
  const globals = new Map();
  function install(name, value) {
    globals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
    Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  }
  t.after(() => {
    window.close();
    for (const [name, descriptor] of globals) {
      if (descriptor) Object.defineProperty(globalThis, name, descriptor);
      else delete globalThis[name];
    }
  });
  window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  window.HTMLDialogElement.prototype.close = function () { this.open = false; this.dispatchEvent(new window.Event('close')); };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  const searches = [];
  install('fetch', async (input) => {
    const url = new URL(String(input), 'https://workbench.example');
    if (url.pathname.endsWith('/workspaces')) return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (url.pathname.endsWith('/connector_catalog')) {
      searches.push(url.searchParams.get('search'));
      return Response.json({ data: [], total: 0 });
    }
    if (['/sources', '/destinations', '/connections', '/jobs', '/tags', '/declarative_sources'].some((part) => url.pathname.endsWith(part))) {
      return Response.json({ data: [], total: 0 });
    }
    throw new Error('Unexpected request ' + url.pathname);
  });
  const find = (selector, root = window.document) => {
    const element = root.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  const input = (element, value) => {
    element.value = value;
    element.dispatchEvent(new window.Event('input', { bubbles: true }));
  };
  const change = (element, value) => {
    element.value = value;
    element.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-action="open-catalog"]').click();
  await waitFor(() => window.document.querySelector('#catalog-search'), 'catalog');
  input(find('#catalog-search'), 'post');
  input(find('#catalog-search'), 'postgres');
  await waitFor(() => searches.includes('postgres'), 'search');
  assert.equal(searches.includes('post'), false);
  find('[data-page="sources"]').click();
  find('[data-action="manage-declarative-sources"]').click();
  await waitFor(() => window.document.querySelector('[data-action="create-declarative-source"]'), 'definitions');
  find('[data-action="create-declarative-source"]').click();
  await waitFor(() => window.document.querySelector('[data-builder-stream-row]'), 'builder');
  let row = find('[data-builder-stream-row]');
  input(find('[name="builderStreamName"]', row), 'stream_2');
  assert.equal(find('legend', row).textContent, 'stream_2');
  find('[data-action="builder-add-stream"]').click();
  let rows = [...window.document.querySelectorAll('[data-builder-stream-row]')];
  assert.equal(rows.length, 2);
  assert.equal(find('[name="builderStreamName"]', rows[1]).value, 'stream_3');
  row = rows[0];
  change(find('[data-builder-pagination]', row), 'CursorPagination');
  assert.equal(find('[name="builderCursorValue"]', row).required, true);
  change(find('[data-builder-page-size-injection]', row), 'body_json');
  const field = find('[name="builderPageSizeFieldName"]', row);
  const path = find('[name="builderPageSizeFieldPath"]', row);
  input(field, '');
  assert.equal(path.required, true);
  input(path, 'pagination.limit');
  assert.equal(field.required, false);
  input(field, 'limit');
  assert.equal(path.required, false);
  find('[data-action="builder-remove-stream"]', rows[1]).click();
  rows = [...window.document.querySelectorAll('[data-builder-stream-row]')];
  assert.equal(rows.length, 1);
  assert.equal(rows[0].querySelector('[data-action="builder-remove-stream"]'), null);
});
