import assert from 'node:assert/strict';
import test from 'node:test';
import { GithubSource } from '../../dist/connectors/github.js';

const config = { access_token: 'local', start_date: '2024-01-01T00:00:00Z', repositories: ['*'] };

async function read(source, settings, name = 'repositories', mode = 'full_refresh') {
  const stream = source.discover(settings).streams.find((entry) => entry.name === name);
  assert.ok(stream);
  const rows = [];
  for await (const message of await source.read(settings, { streams: [{ stream, sync_mode: mode,
    destination_sync_mode: 'append' }] })) {
    if (message.type === 'RECORD') rows.push(message.record.data);
  }
  return rows;
}

test('lists accessible repositories across pages and deduplicates explicit selections', async () => {
  const calls = [];
  const source = new GithubSource({ fetcher: async (input) => {
    const url = new URL(input);
    calls.push(url);
    if (url.pathname === '/user/repos') {
      if (url.searchParams.get('page') === '2') return Response.json([
        { full_name: 'ACME/ONE' }, { full_name: 'z/three' },
      ]);
      assert.equal(url.searchParams.get('visibility'), 'all');
      assert.equal(url.searchParams.get('per_page'), '100');
      return Response.json([{ full_name: 'acme/one' }, { full_name: 'acme/two' }], {
        headers: { link: '<https://api.github.com/user/repos?page=2>; rel="next"' },
      });
    }
    assert.match(url.pathname, /^\/repos\//u);
    return Response.json({ full_name: url.pathname.slice('/repos/'.length) });
  } });
  const rows = await read(source, { ...config, repositories: ['*', 'Acme/One'] });
  assert.deepEqual(rows.map((row) => row.full_name), ['Acme/One', 'acme/two', 'z/three']);
  assert.equal(calls.filter((url) => url.pathname === '/user/repos').length, 2);
});

test('stops repository discovery on malformed or repeated pages', async () => {
  for (const [response, message] of [
    [() => Response.json({ full_name: 'acme/one' }), /must return an array/u],
    [() => Response.json([{}]), /without full_name/u],
    [() => Response.json([{ full_name: 'invalid' }]), /invalid repository name/u],
    [() => Response.json([], { headers: {
      link: '<https://api.github.com/user/repos?affiliation=owner%2Ccollaborator%2Corganization&visibility=all&per_page=100>; rel="next"',
    } }), /repeated pagination URL/u],
  ]) {
    const source = new GithubSource({ fetcher: async () => response() });
    await assert.rejects(read(source, config), message);
  }
});

test('validates incremental date bounds before requesting issues', async () => {
  let calls = 0;
  const source = new GithubSource({ fetcher: async () => { calls += 1; return Response.json([]); } });
  const selected = { ...config, repositories: ['acme/one'] };
  for (const settings of [
    { ...selected, start_date: 'invalid' },
    { ...selected, lookback_window_minutes: -1 },
    { ...selected, lookback_window_minutes: 1.5 },
    { ...selected, lookback_window_minutes: Number.MAX_SAFE_INTEGER },
  ]) await assert.rejects(read(source, settings, 'issues', 'incremental'), /start_date|lookback/u);
  assert.equal(calls, 0);
});
