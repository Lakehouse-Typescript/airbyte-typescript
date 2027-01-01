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

test('editing a connection applies schema policies to newly discovered streams', async (t) => {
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

  const connection = { connectionId: 'connection', name: 'Pipeline', sourceId: 'source', destinationId: 'destination',
    status: 'active', tags: [], schedule: { scheduleType: 'manual' }, schemaChangePolicy: 'approve_changes',
    schemaChangesPending: true, schemaChangeSummary: {
      addedStreams: ['sales.events'], removedStreams: ['sales.old'], addedFields: ['sales.items.note'],
      removedFields: ['sales.items.old'], modifiedFields: ['sales.items.amount'],
      breakingChanges: ['<changed> field type'],
    },
    configurations: { streams: [
      { name: 'items', namespace: 'sales', selected: true, syncMode: 'incremental_append', cursorField: ['updated'] },
      { name: 'items', namespace: 'archive', selected: false, syncMode: 'full_refresh_append' },
    ] } };
  const streams = [
    { streamName: 'items', streamNamespace: 'sales', syncModes: ['incremental_append', 'full_refresh_append'] },
    { streamName: 'items', streamNamespace: 'archive', syncModes: ['full_refresh_append'] },
    { streamName: 'new', syncModes: ['full_refresh_append'] },
  ];
  let releaseSlow;
  let discoveryCalls = 0;
  let failUpdate = true;
  const patches = [];
  install('fetch', async (input, init) => {
    const path = new URL(String(input), 'https://workbench.example').pathname.slice('/api/public/v1'.length);
    if (path === '/workspaces') return Response.json({ data: [
      { workspaceId: 'workspace', name: 'Workspace' }, { workspaceId: 'slow', name: 'Slow' },
    ] });
    if (path === '/connections' && String(input).includes('workspaceIds=slow')) {
      await new Promise(resolve => { releaseSlow = resolve; });
      return Response.json({ data: [{ ...connection, name: 'Stale pipeline' }] });
    }
    if (path === '/connections') return Response.json({ data: [connection, {
      ...connection, connectionId: 'other', name: 'Other pipeline', schemaChangeSummary: undefined,
    }] });
    if (path === '/streams') return Response.json({ streams: ++discoveryCalls === 1 ? [] : streams });
    if (path === '/connections/connection' && init.method === 'PATCH') {
      patches.push(JSON.parse(init.body));
      if (failUpdate) return Response.json({ message: 'Connection update is temporarily unavailable' }, { status: 409 });
      return Response.json(connection);
    }
    if (['/sources', '/destinations', '/tags', '/jobs'].includes(path)) return Response.json({ data: [] });
    throw new Error('Unexpected request ' + path);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, 'Missing ' + selector);
    return element;
  };
  const changePolicy = (value) => {
    const select = find('[data-schema-change-policy]');
    select.value = value;
    select.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  const selected = (index) => find(`[data-stream-selection][data-stream-index="${index}"]`).checked;
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-page="connections"]').click();
  const workspace = find('#workspace-select');
  const selectWorkspace = id => {
    workspace.value = id;
    workspace.dispatchEvent(new window.Event('change', { bubbles: true }));
  };
  selectWorkspace('slow');
  await waitFor(() => releaseSlow, 'delayed workspace request');
  selectWorkspace('workspace');
  await waitFor(() => find('#main-content').textContent.includes('Other pipeline'), 'new workspace data');
  releaseSlow();
  await delay(0);
  assert.equal(workspace.value, 'workspace');
  assert.doesNotMatch(find('#main-content').textContent, /Stale pipeline/u);
  assert.match(find('#main-content').textContent, /Schema changes ready to review/u);
  find('[data-action="connection-menu"]').click();
  find('[data-action="edit-connection"]').click();
  await waitFor(() => window.document.querySelector('#stream-results')?.textContent.includes('No streams'), 'empty discovery');
  const summary = find('[data-form="edit-connection"] .discovery-hint');
  for (const value of ['sales.events', 'sales.old', 'sales.items.note', 'sales.items.old',
    'sales.items.amount', '<changed> field type', 'Save changes to approve']) {
    assert.ok(summary.textContent.includes(value));
  }
  assert.equal(summary.querySelector('changed'), null);
  assert.equal(find('[data-form="edit-connection"] [type="submit"]').disabled, true);
  find('[data-action="discover-streams"]').click();
  await waitFor(() => window.document.querySelectorAll('[data-stream-selection]').length === 3, 'streams');
  assert.deepEqual([0, 1, 2].map(selected), [true, false, false]);
  changePolicy('propagate_all');
  assert.deepEqual([0, 1, 2].map(selected), [true, false, true]);
  changePolicy('propagate_fields');
  assert.deepEqual([0, 1, 2].map(selected), [true, false, false]);
  changePolicy('propagate_all');
  const form = find('[data-form="edit-connection"]');
  const submit = () => form.dispatchEvent(new window.Event('submit', { bubbles: true, cancelable: true }));
  const selections = [...form.querySelectorAll('[data-stream-selection]')];
  const selectedBefore = selections.map((selection) => selection.checked);
  for (const selection of selections) {
    selection.checked = false;
    selection.dispatchEvent(new window.Event('change', { bubbles: true }));
  }
  submit();
  await waitFor(() => find('[data-form-error]').textContent.includes('Select at least one stream'), 'selection error');
  assert.equal(patches.length, 0);
  selections.forEach((selection, index) => {
    selection.checked = selectedBefore[index];
    selection.dispatchEvent(new window.Event('change', { bubbles: true }));
  });
  const first = find('[data-stream-selection][data-stream-index="0"]');
  const mode = first.closest('.stream-option').querySelector('[data-stream-mode]');
  const previousMode = mode.value;
  mode.value = '';
  submit();
  await waitFor(() => find('[data-form-error]').textContent.includes('Choose a sync mode for items'), 'mode error');
  assert.equal(patches.length, 0);
  mode.value = previousMode;
  submit();
  await waitFor(() => find('[data-form-error]').textContent.includes('temporarily unavailable'), 'update error');
  assert.equal(find('#modal').open, true);
  failUpdate = false;
  submit();
  await waitFor(() => patches.length === 2 && !find('#modal').open, 'saved connection');
  assert.deepEqual(patches[1], patches[0]);
  assert.equal(patches[0].schemaChangePolicy, 'propagate_all');
  assert.deepEqual(patches[0].configurations.streams.map(({ name, namespace, selected }) => [name, namespace, selected]),
    [['items', 'sales', true], ['items', 'archive', false], ['new', undefined, true]]);
  assert.deepEqual(patches[0].configurations.streams[0].cursorField, ['updated']);
  streams[0].syncModes = ['full_refresh_overwrite', 'full_refresh_append'];
  find('[data-action="connection-menu"][data-id="other"]').click();
  find('[data-action="edit-connection"]').click();
  await waitFor(() => window.document.querySelector('[data-stream-mode]'), 'replacement mode');
  const replacement = find('[data-stream-mode]');
  assert.equal(replacement.value, '');
  assert.match(replacement.selectedOptions[0].textContent, /incremental_append/u);
  assert.equal(find('[data-form="edit-connection"] [type="submit"]').disabled, true);
  replacement.value = 'full_refresh_append';
  replacement.dispatchEvent(new window.Event('change', { bubbles: true }));
  assert.equal(find('[data-form="edit-connection"] [type="submit"]').disabled, false);
  const fallback = find('[data-form="edit-connection"] .discovery-hint');
  assert.match(fallback.textContent, /Discover streams and save the connection/u);
});
