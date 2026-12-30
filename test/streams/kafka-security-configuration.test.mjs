import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDestination, KafkaSource } from '../../dist/connectors/kafka.js';

test('maps Kafka authentication settings and validates incomplete credentials', async (t) => {
  const { KafkaJS } = await import('@confluentinc/kafka-javascript');
  const original = KafkaJS.Kafka;
  const originalRegion = process.env.AWS_REGION, originalDefaultRegion = process.env.AWS_DEFAULT_REGION;
  const configurations = [];
  let disconnects = 0;
  class Kafka {
    constructor(config) { configurations.push(config); }
    admin() { return { async connect() {}, async listTopics() { return []; }, async disconnect() { disconnects++; } }; }
    producer() { return { async connect() {}, async disconnect() { disconnects++; } }; }
  }
  KafkaJS.Kafka = Kafka;
  delete process.env.AWS_REGION;
  delete process.env.AWS_DEFAULT_REGION;
  t.after(() => {
    KafkaJS.Kafka = original;
    if (originalRegion === undefined) delete process.env.AWS_REGION;
    else process.env.AWS_REGION = originalRegion;
    if (originalDefaultRegion === undefined) delete process.env.AWS_DEFAULT_REGION;
    else process.env.AWS_DEFAULT_REGION = originalDefaultRegion;
  });
  const source = new KafkaSource(), destination = new KafkaDestination();
  const base = { bootstrap_servers: 'broker.us-east-1.amazonaws.com:9098',
    subscription: { subscription_type: 'assign', topic_partitions: 'items:0' }, topic_pattern: 'items' };
  const protocol = (mechanism, jaas, extra = {}) => ({ security_protocol: 'SASL_SSL',
    sasl_mechanism: mechanism, sasl_jaas_config: jaas, ...extra });
  const check = async (settings, connector = source) => connector.check({ ...base, protocol: settings });
  for (const mechanism of ['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512']) {
    assert.equal((await check(protocol(mechanism, 'required username="reader" password="pass";'))).status, 'SUCCEEDED');
    const config = configurations.at(-1);
    assert.equal(config['sasl.mechanisms'], mechanism);
    assert.equal(config['sasl.username'], 'reader');
    assert.equal(config['sasl.password'], 'pass');
  }
  assert.equal((await check(protocol('GSSAPI', 'serviceName="service" principal="user" keyTab="/keytab";'), destination)).status, 'SUCCEEDED');
  assert.equal(configurations.at(-1)['sasl.kerberos.service.name'], 'service');
  assert.equal(configurations.at(-1)['sasl.kerberos.principal'], 'user');
  assert.equal(configurations.at(-1)['sasl.kerberos.keytab'], '/keytab');
  assert.equal((await check(protocol('OAUTHBEARER', 'client.id="id" client.secret="secret" scope="read";',
    { oauthbearer_token_endpoint_url: 'https://auth.example/token' }))).status, 'SUCCEEDED');
  assert.equal(configurations.at(-1)['sasl.oauthbearer.client.id'], 'id');
  assert.equal(configurations.at(-1)['sasl.oauthbearer.scope'], 'read');
  assert.equal((await check(protocol('AWS_MSK_IAM', ''))).status, 'SUCCEEDED');
  assert.equal(typeof configurations.at(-1).oauthbearer_token_refresh_cb, 'function');
  assert.equal(disconnects, 6);
  for (const [settings, message] of [
    [protocol('PLAIN', 'username="reader";'), /username and password/u],
    [protocol('OAUTHBEARER', ''), /endpoint_url is required/u],
    [protocol('OAUTHBEARER', '', { oauthbearer_token_endpoint_url: 'https://auth.example/token' }), /clientId and clientSecret/u],
    [protocol('OAUTHBEARER', 'clientId=id clientSecret=secret;', { oauthbearer_token_endpoint_url: 'invalid' }), /absolute URL/u],
    [protocol('OAUTHBEARER', 'clientId=id clientSecret=secret;', { oauthbearer_token_endpoint_url: 'http://auth.example/token' }), /HTTPS/u],
    [protocol('OTHER', ''), /not supported/u],
  ]) {
    const result = await check(settings);
    assert.equal(result.status, 'FAILED');
    assert.match(result.message, message);
  }
  assert.equal(configurations.length, 6);
});
