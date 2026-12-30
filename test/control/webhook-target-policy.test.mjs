import assert from 'node:assert/strict';
import test from 'node:test';
import { createPublicWebhookDispatcher, WebhookTargetPolicyError } from '../../dist/control-plane/webhook-target-policy.js';

test('webhook dispatchers accept public addresses and reject local targets', async () => {
  const signal = new AbortController().signal;
  for (const url of ['https://1.1.1.1/webhook', 'https://[2606:4700:4700::1111]/webhook']) {
    const dispatcher = await createPublicWebhookDispatcher(url, signal);
    await dispatcher.close();
  }
  for (const url of ['not a URL', 'file:///webhook', 'https://user@example.com/webhook',
    'http://127.0.0.1/webhook', 'http://[::1]/webhook']) {
    await assert.rejects(createPublicWebhookDispatcher(url, signal), WebhookTargetPolicyError);
  }
});

test('webhook address lookup respects cancellation', async () => {
  const controller = new AbortController();
  const reason = new Error('Delivery cancelled');
  controller.abort(reason);
  await assert.rejects(createPublicWebhookDispatcher('https://1.1.1.1/webhook', controller.signal),
    (error) => error === reason);
});
