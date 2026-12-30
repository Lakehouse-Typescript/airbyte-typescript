import assert from 'node:assert/strict';
import { gzipSync } from 'node:zlib';
import test from 'node:test';
import { AmazonSellerPartnerSource } from '../../dist/connectors/amazon-seller-partner.js';
import { HttpClient } from '../../dist/connectors/http.js';

const stamp = (offset) => new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
const config = { aws_environment: 'PRODUCTION', region: 'US', account_type: 'Seller',
  lwa_app_id: 'id', lwa_client_secret: 'secret', refresh_token: 'refresh',
  replication_start_date: `${stamp(-2)}T00:00:00Z`, replication_end_date: `${stamp(-2)}T23:59:59Z` };
function makeSource(handler) {
  const client = new HttpClient({ maxRetries: 0, fetcher: async (input, init) => {
    const url = new URL(input);
    if (url.hostname === 'api.amazon.com') {
      const body = new URLSearchParams(init.body);
      assert.equal(body.get('client_id'), 'id');
      assert.equal(body.get('refresh_token'), 'refresh');
      return Response.json({ access_token: 'token', expires_in: 3600 });
    }
    if (url.hostname !== 'download.example') assert.equal(new Headers(init.headers).get('x-amz-access-token'), 'token');
    return handler(url, init);
  } });
  return new AmazonSellerPartnerSource({ client });
}
async function read(source, configuration, name, mode = 'full_refresh', state = []) {
  const stream = source.discover(configuration).streams.find((item) => item.name === name);
  assert.ok(stream, name);
  const messages = [];
  for await (const message of source.read(configuration, { streams: [{ stream, sync_mode: mode,
    destination_sync_mode: 'append' }] }, state)) messages.push(message);
  return messages;
}
const rows = (messages) => messages.filter((m) => m.type === 'RECORD').map((m) => m.record.data);

test('Amazon reads orders and their paginated items with marketplace and cursor fields', async () => {
  const calls = [];
  const source = makeSource(async (url) => {
    calls.push(url);
    if (url.pathname === '/orders/v0/orders') {
      assert.equal(url.searchParams.get('MarketplaceIds'), 'ATVPDKIKX0DER');
      return Response.json({ payload: url.searchParams.has('NextToken')
        ? { Orders: [{ AmazonOrderId: 'two', LastUpdateDate: config.replication_start_date }] }
        : { Orders: [{ AmazonOrderId: 'one', LastUpdateDate: config.replication_start_date }], NextToken: 'next' } });
    }
    if (url.pathname.includes('/orderItems')) {
      const id = url.pathname.split('/')[4];
      return Response.json({ payload: url.searchParams.has('NextToken')
        ? { OrderItems: [{ OrderItemId: `${id}-2` }] }
        : { OrderItems: [{ OrderItemId: `${id}-1` }], NextToken: 'next-item' } });
    }
    throw new Error('Unexpected ' + url);
  });
  assert.equal((await source.check(config)).status, 'SUCCEEDED');
  assert.deepEqual(rows(await read(source, config, 'Orders')).map((r) => r.AmazonOrderId), ['one', 'two']);
  const items = rows(await read(source, config, 'OrderItems', 'incremental'));
  assert.deepEqual(items.map((r) => r.OrderItemId), ['one-1', 'one-2', 'two-1', 'two-2']);
  assert.ok(items.every((r) => r.marketplaceId === 'ATVPDKIKX0DER' && r.LastUpdateDate === config.replication_start_date));
  assert.ok(calls.some((url) => url.searchParams.get('NextToken') === 'next-item'));
});

test('Amazon reads financial and inbound records and detects repeated tokens', async () => {
  const source = makeSource(async (url) => {
    if (url.pathname.endsWith('/financialEventGroups')) return Response.json({ payload: {
      FinancialEventGroupList: [{ FinancialEventGroupId: 'group', FinancialEventGroupStart: config.replication_start_date }],
    } });
    if (url.pathname.endsWith('/financialEvents')) return Response.json({ payload: { FinancialEvents: { ShipmentEventList: [{ id: 'event' }] } } });
    if (url.pathname.endsWith('/shipments')) return Response.json({ payload: { ShipmentData: [{ ShipmentId: 'ship' }] } });
    if (url.pathname.endsWith('/shipments/ship/items')) return Response.json({ payload: { ItemData: [{ SellerSKU: 'sku' }] } });
    throw new Error('Unexpected ' + url);
  });
  assert.equal(rows(await read(source, config, 'ListFinancialEventGroups'))[0].FinancialEventGroupId, 'group');
  const events = rows(await read(source, config, 'ListFinancialEvents'));
  assert.equal(events[0].ShipmentEventList[0].id, 'event');
  assert.ok(events[0].PostedBefore);
  assert.equal(rows(await read(source, config, 'FbaInboundShipments'))[0].ShipmentId, 'ship');
  assert.deepEqual(rows(await read(source, config, 'FbaInboundShipmentItems'))[0], {
    SellerSKU: 'sku', ShipmentId: 'ship', marketplaceId: 'ATVPDKIKX0DER',
  });
  const repeated = makeSource(async () => Response.json({ payload: { Orders: [], NextToken: 'same' } }));
  await assert.rejects(read(repeated, config, 'Orders'), /repeated.*token/iu);
});

test('Amazon selects vendor streams and applies their date windows', async () => {
  const calls = [];
  const vendor = { ...config, account_type: 'Vendor', region: 'DE', aws_environment: 'SANDBOX' };
  const source = makeSource(async (url) => {
    calls.push(url);
    assert.equal(url.hostname, 'sandbox.sellingpartnerapi-EU.amazon.com'.toLowerCase());
    const key = url.pathname.endsWith('purchaseOrdersStatus') ? 'ordersStatus'
      : url.pathname.endsWith('shippingLabels') ? 'shippingLabels' : 'orders';
    return Response.json({ payload: { [key]: [{ purchaseOrderNumber: 'po' }] } });
  });
  assert.equal(source.discover(vendor).streams.some((s) => s.name === 'Orders'), false);
  assert.equal((await source.check(vendor)).status, 'SUCCEEDED');
  for (const name of ['VendorOrders', 'VendorOrdersStatus', 'VendorDirectFulfillmentShipping']) {
    const data = rows(await read(source, vendor, name));
    assert.equal(data[0].purchaseOrderNumber, 'po');
    assert.ok(data[0].changedBefore || data[0].createdBefore);
  }
  assert.ok(calls.some((url) => url.searchParams.has('changedAfter')));
  assert.ok(calls.some((url) => url.searchParams.has('createdAfter')));
});

test('Amazon reuses matching reports, refreshes expired download URLs, and parses TSV', async () => {
  let documents = 0;
  let downloads = 0;
  const source = makeSource(async (url, init) => {
    if (url.hostname === 'download.example') {
      downloads++;
      return downloads === 1 ? new Response('expired', { status: 403 })
        : new Response(gzipSync(Buffer.from('listing-id\titem-name\n001\tCoffee\n')));
    }
    if (url.pathname.endsWith('/reports') && (init.method ?? 'GET') === 'GET') return Response.json({ reports: [
      { reportId: 'wrong', reportType: 'OTHER', processingStatus: 'IN_QUEUE' },
      { reportId: 'existing', reportType: 'GET_MERCHANT_LISTINGS_DATA', processingStatus: 'IN_PROGRESS' },
    ] });
    if (url.pathname.endsWith('/reports/existing')) return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (url.pathname.endsWith('/documents/doc')) {
      documents++;
      return Response.json({ url: 'https://download.example/file', compressionAlgorithm: 'GZIP' });
    }
    throw new Error('Unexpected ' + url);
  });
  const data = rows(await read(source, config, 'GET_MERCHANT_LISTINGS_DATA'));
  assert.equal(data[0]['listing-id'], '001');
  assert.equal(data[0]['item-name'], 'Coffee');
  assert.equal(documents, 2);
  assert.equal(downloads, 2);
});

test('Amazon creates report windows with options and handles settlement listings', async () => {
  const created = [];
  const source = makeSource(async (url, init) => {
    if (url.hostname === 'download.example') return new Response('order-id\tamount\n123\t4.50\n');
    if (url.pathname.endsWith('/documents/doc')) return Response.json({ url: 'https://download.example/file' });
    if (url.pathname.endsWith('/reports/r')) return Response.json({ processingStatus: 'DONE', reportDocumentId: 'doc' });
    if (url.pathname.endsWith('/reports') && init.method === 'POST') {
      created.push(JSON.parse(init.body));
      return Response.json({ reportId: 'r' });
    }
    if (url.pathname.endsWith('/reports')) {
      if (url.searchParams.get('reportTypes') === 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2') {
        return Response.json(url.searchParams.has('nextToken') ? { reports: [] } : { reports: [
          { reportId: 'r', processingStatus: 'DONE', reportDocumentId: 'doc', createdTime: config.replication_end_date },
          { reportId: 'bad', processingStatus: 'CANCELLED' },
        ], nextToken: 'next' });
      }
      return Response.json({ reports: [] });
    }
    throw new Error('Unexpected ' + url);
  });
  const report = rows(await read(source, { ...config, sales_and_traffic_report_asin_granularity: 'CHILD' }, 'GET_SALES_AND_TRAFFIC_REPORT'));
  assert.equal(report[0]['order-id'], '123');
  assert.equal(created[0].reportOptions.asinGranularity, 'CHILD');
  assert.ok(created[0].dataStartTime && created[0].dataEndTime);
  const settlements = rows(await read(source, config, 'GET_V2_SETTLEMENT_REPORT_DATA_FLAT_FILE_V2'));
  assert.equal(settlements[0].amount, '4.50');
});

test('Amazon surfaces report and API failures without checkpointing', async () => {
  const denied = makeSource(async () => Response.json({ errors: [{ message: 'bad input' }] }, { status: 400 }));
  assert.match((await denied.check(config)).message, /bad input/u);
  const failed = makeSource(async (url, init) => {
    if (url.pathname.endsWith('/reports') && init.method === 'POST') return Response.json({ reportId: 'r' });
    if (url.pathname.endsWith('/reports')) return Response.json({ reports: [] });
    return Response.json({ processingStatus: 'FATAL', processingEndTime: 'today' });
  });
  await assert.rejects(read(failed, config, 'GET_MERCHANT_LISTINGS_DATA'), /FATAL/u);
});
