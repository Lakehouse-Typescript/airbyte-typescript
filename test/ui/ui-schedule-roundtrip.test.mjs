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

test('preserves basic and cron schedules while editing a connection', async (t) => {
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
  window.HTMLDialogElement.prototype.close = function () { this.open = false; this.dispatchEvent(new window.Event('close')); };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
  const connection = { connectionId: 'connection', name: 'Pipeline', sourceId: 'source', destinationId: 'destination',
    status: 'active', tags: [], namespaceDefinition: 'source', schedule: { scheduleType: 'manual' },
    configurations: { streams: [{ name: 'items', selected: true, syncMode: 'full_refresh_append' }] } };
  const patches = [];
  let loads = 0;
  install('fetch', async (input, init = {}) => {
    const path = new URL(String(input), 'https://workbench.example').pathname.slice('/api/public/v1'.length);
    if (path === '/workspaces') return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (path === '/connections') { loads++; return Response.json({ data: [connection] }); }
    if (path === '/streams') return Response.json({ streams: [{ streamName: 'items', syncModes: ['full_refresh_append', 'incremental_deduped_history'] }] });
    if (path === '/connections/connection' && init.method === 'PATCH') {
      const patch = JSON.parse(init.body);
      patches.push(patch);
      Object.assign(connection, patch);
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
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  for (const [schedule, selected, expected, modeSettings, expectedMode] of [
    [{ scheduleType: 'basic', basicTiming: 'every 1 hour' }, 'EVERY_1_HOUR', { scheduleType: 'basic', basicTiming: 'EVERY_1_HOUR' },
      { sync_mode: 'full_refresh', destination_sync_mode: 'append' }, 'full_refresh_append'],
    [{ scheduleType: 'basic', basicTiming: 'EVERY_5_MINUTES' }, 'EVERY_5_MINUTES',
      { scheduleType: 'basic', basicTiming: 'EVERY_5_MINUTES' },
      { syncMode: 'incremental', destinationSyncMode: 'append_dedup' }, 'incremental_deduped_history'],
    [{ scheduleType: 'cron', cronExpression: '0 8 * * *', timeZone: 'Europe/Berlin' }, 'cron',
      { scheduleType: 'cron', cronExpression: '0 8 * * *', cronDialect: 'unix', timeZone: 'Europe/Berlin' },
      { syncMode: 'full_refresh_append' }, 'full_refresh_append'],
  ]) {
    connection.schedule = schedule;
    connection.configurations = { streams: [{ name: 'items', selected: true, ...modeSettings }] };
    const before = loads;
    find('[data-page="jobs"]').click();
    find('[data-action="refresh-data"]').click();
    await waitFor(() => loads > before, 'workspace refresh');
    await delay(10);
    find('[data-page="connections"]').click();
    find('[data-action="connection-menu"]').click();
    find('[data-action="edit-connection"]').click();
    await waitFor(() => window.document.querySelector('[data-stream-selection]'), 'stream discovery');
    assert.equal(find('[data-connection-schedule]').value, selected);
    assert.equal(find('[data-stream-mode]').value, expectedMode);
    if (selected === 'cron') assert.equal(find('[name="cronDialect"]').value, 'unix');
    const count = patches.length;
    find('[data-form="edit-connection"]').dispatchEvent(new window.Event('submit', { bubbles: true, cancelable: true }));
    await waitFor(() => patches.length > count && !find('#modal').open, 'saved schedule');
    assert.deepEqual(patches.at(-1).schedule, expected);
    assert.equal(patches.at(-1).configurations.streams[0].syncMode, expectedMode);
  }
});
