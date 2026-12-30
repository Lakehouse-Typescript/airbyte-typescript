import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { AmazonSellerPartnerSource } from '../../dist/connectors/amazon-seller-partner.js';
import { HttpClient } from '../../dist/connectors/http.js';

const config = { aws_environment: 'PRODUCTION', region: 'US', account_type: 'Seller',
  lwa_app_id: 'id', lwa_client_secret: 'secret', refresh_token: 'refresh',
  replication_start_date: new Date(Date.now() - 3600000).toISOString(), replication_end_date: new Date().toISOString() };
const xml = '<AmazonEnvelope><Message><OrderReport><SKU code="0007">000123</SKU>'
  + '<Description>Grüße</Description><Quantity>2</Quantity><Available>false</Available></OrderReport></Message></AmazonEnvelope>';

async function readReport(bytes, compression, streamName = 'GET_XML_BROWSE_TREE_DATA') {
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.hostname === 'api.amazon.com') return Response.json({ access_token: 'token', expires_in: 3600 });
    if (url.hostname === 'reports.example') return new Response(bytes);
    if (url.pathname.endsWith('/documents/doc')) {
      return Response.json({ url: 'https://reports.example/document', ...(compression ? { compressionAlgorithm: compression } : {}) });
    }
    if (url.pathname.endsWith('/reports/report')) {
      return Response.json({ reportId: 'report', processingStatus: 'DONE', reportDocumentId: 'doc' });
    }
    if (url.pathname.endsWith('/reports') && (init?.method ?? 'GET') === 'GET') {
      return Response.json({ reports: [] });
    }
    if (url.pathname.endsWith('/reports') && init?.method === 'POST') return Response.json({ reportId: 'report' });
    throw new Error('Unexpected request ' + url);
  } });
  const source = new AmazonSellerPartnerSource({ client });
  const stream = source.discover(config).streams.find((entry) => entry.name === streamName);
  const messages = [];
  try {
    for await (const message of source.read(config, { streams: [{ stream, sync_mode: 'full_refresh', destination_sync_mode: 'append' }] })) {
      messages.push(message);
    }
  } catch (error) {
    error.messages = messages;
    throw error;
  }
  return messages;
}

test('Amazon XML reports preserve text and declared encodings', async () => {
  const utf16 = Buffer.from('<?xml version="1.0" encoding="UTF-16"?>' + xml, 'utf16le');
  const bigEndian = Buffer.from(utf16).swap16();
  const cases = [
    [Buffer.from(xml, 'utf8')],
    [gzipSync(Buffer.from('<?xml version="1.0" encoding="UTF-8"?>' + xml, 'utf8')), 'GZIP'],
    [Buffer.from('<?xml version="1.0" encoding="ISO-8859-1"?>' + xml, 'latin1')],
    [Buffer.concat([Buffer.from([0xff, 0xfe]), utf16])],
    [Buffer.concat([Buffer.from([0xfe, 0xff]), bigEndian])],
  ];
  for (const [bytes, compression] of cases) {
    const messages = await readReport(bytes, compression);
    const records = messages.filter((message) => message.type === 'RECORD');
    assert.equal(records.length, 1);
    assert.deepEqual(records[0].record.data, { SKU: { value: '000123', code: '0007' }, Description: 'Grüße',
      Quantity: '2', Available: 'false', marketplaceId: 'ATVPDKIKX0DER', dataEndTime: records[0].record.data.dataEndTime });
    assert.equal(messages.at(-1).type, 'STATE');
  }
});

test('Amazon XML reports reject malformed or invalid text before checkpointing', async () => {
  for (const [bytes, message] of [
    [Buffer.from('<AmazonEnvelope><Message></AmazonEnvelope>'), /invalid XML/iu],
    [Buffer.from([0x3c, 0x41, 0x3e, 0xff, 0x3c, 0x2f, 0x41, 0x3e]), /encoding|invalid text/iu],
  ]) {
    await assert.rejects(readReport(bytes), (error) => {
      assert.match(error.message, message);
      assert.deepEqual(error.messages, []);
      return true;
    });
  }
});

test('Amazon JSON reports preserve UTF-8 and reject lossy numbers', async () => {
  const stream = 'GET_MERCHANT_LISTINGS_DATA';
  const messages = await readReport(Buffer.from('{"title":"Grüße","id":"9007199254740993"}'), undefined, stream);
  const data = messages.find((message) => message.type === 'RECORD').record.data;
  assert.equal(data.title, 'Grüße');
  assert.equal(data.id, '9007199254740993');
  await assert.rejects(readReport(Buffer.from('{"id":9007199254740993}'), undefined, stream), (error) => {
    assert.match(error.message, /number.*precision/iu);
    assert.deepEqual(error.messages, []);
    return true;
  });
});
