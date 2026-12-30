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
  assert.fail(`Timed out waiting for ${description}`);
}

test('shows recent connector events, escapes messages and handles refresh failures', async (t) => {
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
  window.HTMLDialogElement.prototype.showModal = function () { this.open = true; };
  window.HTMLDialogElement.prototype.close = function () {
    this.open = false;
    this.dispatchEvent(new window.Event('close'));
  };
  for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
    'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
    'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);

  const job = {
    jobId: 'job/1', connectionId: 'connection', jobType: 'refresh', status: 'failed',
    createdAt: '2026-01-02T12:00:00Z', startedAt: '2026-01-02T12:01:00Z', endedAt: '2026-01-02T12:02:00Z',
    cancelRequestedAt: '2026-01-02T12:01:30Z', errorMessage: '<script>job error</script>',
    refreshMode: 'remove_records', streamDescriptors: [{ namespace: '<sales>', name: 'orders' }, { name: 'customers' }],
    result: { recordCountsScope: 'checkpointed', recordsRead: 12, recordsCommitted: 9, recordsRejected: 1, checkpointsCommitted: 2 },
  };
  const attempt = { attemptNumber: 1, status: 'failed', startedAt: job.startedAt, endedAt: job.endedAt,
    recordsRead: 12, recordsCommitted: 9, recordsRejected: 1, checkpointsCommitted: 2,
    failureType: 'system_error', errorMessage: '<b>attempt error</b>' };
  const messages = [
    { type: 'LOG', log: { level: 'ERROR', message: '<img src=x>', stack_trace: 'stack' } },
    { type: 'LOG', log: { message: 'fallback log' } },
    { type: 'TRACE', trace: { type: 'ERROR', error: { failure_type: 'system_error', message: 'failed', internal_message: 'detail', stack_trace: 'trace stack' } } },
    { type: 'TRACE', trace: { stream_status: { stream_descriptor: { name: 'orders' }, status: 'COMPLETE' } } },
    { type: 'TRACE', trace: { stream_status: {} } },
    { type: 'TRACE', trace: { type: 'ESTIMATE', estimate: { rows: 5 } } },
    { type: 'TRACE', trace: {} },
    { type: 'STATE', state: { data: 'cursor' } },
    { unexpected: true },
  ];
  const events = messages.map((message, index) => ({ message, createdAt: job.createdAt, sequence: index + 5,
    ...(index === 0 ? { attemptNumber: 1 } : {}) }));
  const requests = [];
  let mode = 'events';
  install('fetch', async (input) => {
    const path = String(input);
    requests.push(path);
    const url = new URL(path, 'https://workbench.example');
    const endpoint = decodeURIComponent(url.pathname.slice('/api/public/v1'.length));
    if (endpoint === '/workspaces') return Response.json({ data: [{ workspaceId: 'workspace', name: 'Workspace' }] });
    if (endpoint === '/connections') return Response.json({ data: [{ connectionId: 'connection', name: 'Pipeline',
      tags: [], status: 'active', namespaceDefinition: 'source', prefix: '', schedule: { scheduleType: 'manual' } }] });
    if (endpoint === '/jobs') return Response.json({ data: [job] });
    if (endpoint === '/jobs/job/1') return Response.json(job);
    if (endpoint === '/jobs/job/1/attempts') return Response.json(mode === 'empty' ? [] : [attempt]);
    if (endpoint === '/jobs/job/1/events') {
      if (mode === 'error') return Response.json({ message: '<b>events unavailable</b>' }, { status: 500 });
      if (mode === 'empty') return Response.json({ data: [], total: 0, limit: 100 });
      return Response.json({ data: events, total: 105, limit: 100 });
    }
    if (['/sources', '/destinations', '/tags'].includes(endpoint)) return Response.json({ data: [] });
    throw new Error(`Unexpected request ${path}`);
  });
  const find = (selector) => {
    const element = window.document.querySelector(selector);
    assert.ok(element, `Missing ${selector}`);
    return element;
  };
  await import('../../dist/ui/app.js');
  await waitFor(() => find('#api-indicator').textContent.includes('Connected'), 'connection');
  find('[data-page="jobs"]').click();
  find('[data-action="job-details"]').click();
  await waitFor(() => window.document.querySelectorAll('.job-event').length === events.length, 'connector events');
  const modal = find('#modal');
  assert.match(modal.textContent, /latest 9 of 105 events/);
  assert.match(modal.textContent, /Socket record totals/);
  assert.match(modal.textContent, /Remove earlier records/);
  assert.match(modal.textContent, /<sales>\.orders, customers/);
  assert.match(modal.textContent, /<script>job error<\/script>/);
  assert.match(modal.textContent, /system_error: <b>attempt error<\/b>/);
  assert.deepEqual([...modal.querySelectorAll('.job-event-meta strong')].map((item) => item.textContent),
    ['ERROR', 'LOG', 'Error trace · system_error', 'Stream complete', 'Stream updated', 'ESTIMATE trace', 'TRACE trace', 'STATE', 'Event']);
  assert.equal(modal.querySelector('script, img, b'), null);
  assert.equal(modal.querySelector('.job-event pre').textContent, '<img src=x>\nstack');
  assert.ok(requests.some((path) => path.endsWith('/jobs/job%2F1/events?limit=100&offset=5')));
  mode = 'error';
  find('[data-action="refresh-job-details"]').click();
  await waitFor(() => modal.textContent.includes('Job details unavailable'), 'refresh error');
  assert.match(modal.textContent, /<b>events unavailable<\/b>/);
  assert.equal(modal.querySelector('b'), null);
  modal.close();
  mode = 'empty';
  find('[data-action="job-details"]').click();
  await waitFor(() => modal.textContent.includes('No connector events have been recorded'), 'empty events');
  assert.match(modal.textContent, /No attempts have started/);
});
