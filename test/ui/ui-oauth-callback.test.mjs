import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { JSDOM } from 'jsdom';

const nonce = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee';
const html = await readFile(new URL('../../src/ui/index.html', import.meta.url), 'utf8');
const app = new URL('../../dist/ui/app.js', import.meta.url).href;

test('relays OAuth callbacks safely and handles unavailable return channels', async () => {
  const cases = [
    { query: { airbyte_oauth_callback: nonce, secret_id: 'secret' }, role: 'source', message: { secretId: 'secret' } },
    { query: { airbyte_oauth_callback: nonce, airbyte_oauth_actor: 'destination', error: 'access_denied' },
      role: 'destination', message: { error: 'access_denied' } },
    { query: { airbyte_oauth_callback: nonce, secret_id: 'x'.repeat(2049), error: 'x'.repeat(129) }, role: 'source', message: {} },
    { query: { airbyte_oauth_callback: 'invalid' }, error: true },
    { query: { airbyte_oauth_callback: nonce, airbyte_oauth_actor: 'unknown' }, error: true },
    { query: { airbyte_oauth_callback: nonce }, unavailable: true, error: true },
    { query: { airbyte_oauth_callback: nonce }, broken: true, error: true },
  ];
  for (const [index, scenario] of cases.entries()) {
    const dom = new JSDOM(html, { url: 'https://workbench.example/ui?' + new URLSearchParams(scenario.query) });
    const { window } = dom;
    const originals = new Map();
    const install = (name, value) => {
      originals.set(name, Object.getOwnPropertyDescriptor(globalThis, name));
      Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
    };
    const sent = [], timers = [];
    let closed = 0, popupClosed = false;
    class Channel {
      constructor(name) { if (scenario.broken) throw new Error('Channel unavailable'); this.name = name; }
      postMessage(message) { sent.push([this.name, message]); }
      close() { closed++; }
    }
    const closeWindow = window.close.bind(window);
    window.close = () => { popupClosed = true; };
    window.setTimeout = (callback) => { timers.push(callback); return timers.length; };
    try {
      for (const name of ['window', 'document', 'history', 'location', 'Element', 'HTMLElement', 'HTMLInputElement',
        'HTMLSelectElement', 'HTMLTextAreaElement', 'HTMLFormElement', 'HTMLButtonElement', 'HTMLDetailsElement',
        'HTMLDialogElement', 'HTMLOptionElement', 'FormData']) install(name, name === 'window' ? window : window[name]);
      install('BroadcastChannel', scenario.unavailable ? undefined : Channel);
      await import(app + '?callback-case=' + index);
      assert.equal(window.location.search, '');
      const heading = window.document.querySelector('#main-content h2').textContent;
      if (scenario.error) {
        assert.equal(heading, 'Authorization could not be relayed');
        assert.deepEqual(sent, []);
      } else {
        assert.equal(heading, 'Authorization returned');
        assert.deepEqual(sent, [['airbyte-' + scenario.role + '-oauth:' + nonce,
          { type: 'airbyte-' + scenario.role + '-oauth-result', ...scenario.message }]]);
        assert.equal(timers.length, 1);
        timers[0]();
        assert.equal(closed, 1);
        assert.equal(popupClosed, true);
      }
    } finally {
      for (const [name, descriptor] of originals) {
        if (descriptor) Object.defineProperty(globalThis, name, descriptor); else delete globalThis[name];
      }
      closeWindow();
    }
  }
});
