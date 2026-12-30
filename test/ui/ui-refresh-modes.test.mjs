import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { JSDOM } from 'jsdom';

async function waitFor(check, description) {
  const deadline = Date.now() + 12000;
  while (Date.now() < deadline) {
    if (check()) return;
    await delay(15);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('refresh mode changes preserve compatible selections and submit the chosen streams', async t => {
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
  window.HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new window.Event('close'));
  };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);

  const streams = [
    ['dedup', 'incremental', 'append_dedup', 'sales'],
    ['append', 'incremental', 'append', null],
    ['full', 'full_refresh', 'overwrite', undefined],
  ].map(([name, sync_mode, destination_sync_mode, namespace]) => ({
    stream: { name, ...(namespace === undefined ? {} : { namespace }) }, sync_mode, destination_sync_mode,
  }));
  const tag = { tagId: 'important', name: 'Important', color: 'ff0000' };
  const connection = { connectionId: 'connection', name: 'Pipeline', sourceId: 'source',
    destinationId: 'destination', status: 'active', tags: [tag], schedule: { scheduleType: 'manual' },
    catalog: { streams } };
  const other = { ...connection, connectionId: 'other', name: 'Other pipeline', tags: [] };
  const posts = [];
  let fail = true;
  install('fetch', async (input, init) => {
    const url = new URL(String(input), 'https://workbench.example');
    const path = url.pathname.slice('/api/public/v1'.length);
    if (path === '/workspaces') return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path === '/connections') return Response.json({ data: [connection, other] });
    if (path === '/tags') return Response.json({ data: [tag] });
    if (path === '/jobs' && init?.method === 'POST') {
      posts.push(JSON.parse(init.body));
      return fail ? Response.json({ message: 'Try later' }, { status: 409 }) : Response.json({ jobId: 'job' });
    }
    if (['/sources', '/destinations', '/jobs'].includes(path)) return Response.json({ data: [] });
    throw new Error('Unexpected request ' + path);
  });

  const find = selector => {
    const element = window.document.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  const changeMode = value => {
    const select = find('[data-refresh-mode]');
    select.value = value;
    select.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  const checkbox = name => find('[data-job-stream][data-stream-name="' + name + '"]');
  const submit = () => find('[data-form="create-connection-job"]').dispatchEvent(
    new window.Event('submit', { bubbles: true, cancelable: true }));
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-page="connections"]').click();
  find('[data-action="connection-menu"]').click();
  find('[data-action="refresh-connection"]').click();
  assert.equal(find('[data-refresh-mode]').value, 'retain_records');
  assert.equal(checkbox('dedup').checked, true);
  assert.equal(checkbox('append').checked, true);
  assert.equal(checkbox('full').disabled, true);
  changeMode('remove_records');
  assert.equal(checkbox('dedup').checked, true);
  assert.equal(checkbox('append').disabled, true);
  assert.equal(checkbox('append').checked, false);
  changeMode('retain_records');
  assert.equal(checkbox('append').checked, true);
  checkbox('dedup').click();
  checkbox('append').click();
  assert.equal(find('[data-form="create-connection-job"] [type="submit"]').disabled, true);
  assert.match(find('[data-job-stream-hint]').textContent, /Select at least one/u);
  submit();
  assert.match(find('[data-form-error]').textContent, /Select at least one compatible stream/u);
  changeMode('remove_records');
  assert.equal(checkbox('dedup').checked, false);
  checkbox('dedup').click();
  submit();
  await waitFor(() => find('[data-form-error]').textContent.includes('Try later'), 'failed refresh');
  assert.deepEqual(posts[0], { connectionId: 'connection', jobType: 'refresh', refreshMode: 'remove_records',
    streamDescriptors: [{ name: 'dedup', namespace: 'sales' }] });
  fail = false;
  submit();
  await waitFor(() => !find('#modal').open, 'successful refresh');
  assert.deepEqual(posts[1], posts[0]);

  find('[data-page="connections"]').click();
  const filter = find('[data-connection-tag-filter]');
  filter.value = tag.tagId;
  filter.dispatchEvent(new window.Event('change', { bubbles: true }));
  assert.match(find('#main-content').textContent, /Pipeline/u);
  assert.doesNotMatch(find('#main-content').textContent, /Other pipeline/u);
  find('[data-action="connection-menu"][data-id="connection"]').click();
  find('[data-action="clear-connection"]').click();
  assert.equal(checkbox('full').disabled, false);
  checkbox('append').click();
  checkbox('full').click();
  let confirmed = false;
  window.confirm = (message) => {
    assert.match(message, /dedup|sales\.dedup/u);
    return confirmed;
  };
  submit();
  assert.equal(posts.length, 2);
  confirmed = true;
  submit();
  await waitFor(() => !find('#modal').open, 'successful clear');
  assert.deepEqual(posts[2], { connectionId: 'connection', jobType: 'clear',
    streamDescriptors: [{ name: 'dedup', namespace: 'sales' }] });
});
