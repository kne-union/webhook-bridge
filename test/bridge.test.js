'use strict';

const { expect } = require('chai');
const { Bridge } = require('..');

const jsonResponse = (body, ok = true, status = 200) => ({
  ok,
  status,
  json: async () => body,
  text: async () => JSON.stringify(body)
});

describe('Webhook Bridge', () => {
  it('commit 非 2xx 时走 onError 并标记 commitFailed', async () => {
    const errors = [];
    const bridge = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'http', url: 'http://127.0.0.1:8080/hook' },
      onError: error => errors.push(error),
      fetch: async url => {
        if (String(url).includes('/commit')) {
          return jsonResponse({}, false, 503);
        }
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({ offset: 0, messages: [{ offset: 1, body: '{}' }] });
        }
        return jsonResponse({}, true, 200);
      }
    });
    const result = await bridge.tick();
    expect(result.commitFailed).to.equal(true);
    expect(result.committed).to.equal(1);
    expect(errors).to.have.length(1);
    expect(errors[0].status).to.equal(503);
    expect(errors[0].message).to.match(/Polling commit 失败: HTTP 503/);
  });

  it('HTTP 目标：拉取、转发并提交最后成功 offset', async () => {
    const calls = [];
    const bridge = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      consumerId: 'c1',
      target: { type: 'http', url: 'http://127.0.0.1:8080/hook', headers: { 'x-a': '1' } },
      fetch: async (url, init = {}) => {
        calls.push({ url, init });
        if (String(url).includes('/commit')) {
          return jsonResponse({ offset: 2 });
        }
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({
            offset: 0,
            messages: [
              { offset: 1, body: '{"a":1}' },
              { offset: 2, body: '{"a":2}' }
            ]
          });
        }
        return jsonResponse({}, true, 200);
      }
    });

    const result = await bridge.tick();
    expect(result.committed).to.equal(2);
    expect(calls.some(item => String(item.url).includes('127.0.0.1:8080'))).to.equal(true);
    const commit = calls.find(item => String(item.url).includes('/commit'));
    expect(JSON.parse(commit.init.body)).to.deep.include({ consumerId: 'c1', offset: 2 });
  });

  it('转发非 2xx 时回调 onError 并提交更低 offset', async () => {
    const calls = [];
    const errors = [];
    const bridge = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'http', url: 'http://127.0.0.1:8080/hook' },
      onError: error => errors.push(error),
      fetch: async (url, init = {}) => {
        calls.push({ url, init });
        if (String(url).includes('/commit')) {
          return jsonResponse({});
        }
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({
            offset: 10,
            messages: [
              { offset: 11, body: '{"ok":true}' },
              { offset: 12, body: '{"fail":true}' }
            ]
          });
        }
        if (String(url).includes('8080') && init.body && init.body.includes('fail')) {
          return jsonResponse({}, false, 500);
        }
        return jsonResponse({}, true, 200);
      }
    });

    const result = await bridge.tick();
    expect(result.committed).to.equal(11);
    expect(errors).to.have.length(1);
    expect(errors[0].status).to.equal(500);
    expect(errors[0].message).to.match(/HTTP 转发失败: HTTP 500/);
  });

  it('kafka / rabbitmq / fastify-mq 目标与空批次', async () => {
    const kafkaCalls = [];
    const kafka = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'kafka', endpoint: 'https://kafka.example.com', topic: 't1' },
      fetch: async (url, init = {}) => {
        kafkaCalls.push({ url, init });
        if (String(url).includes('/commit')) return jsonResponse({});
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({ offset: 0, messages: [{ offset: 1, body: '{"x":1}' }] });
        }
        return jsonResponse({}, true, 200);
      }
    });
    await kafka.tick();
    expect(kafkaCalls.some(item => String(item.url).includes('/topics/t1'))).to.equal(true);

    const rabbit = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'rabbitmq', endpoint: 'https://rabbit.example.com', exchange: 'ex', routingKey: 'rk' },
      fetch: async (url, init = {}) => {
        if (String(url).includes('/commit')) return jsonResponse({});
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({ offset: 0, messages: [{ offset: 1, body: '{"x":1}' }] });
        }
        expect(String(url)).to.include('/api/exchanges/');
        expect(JSON.parse(init.body).routing_key).to.equal('rk');
        return jsonResponse({}, true, 200);
      }
    });
    await rabbit.tick();

    const published = [];
    const mqInProcess = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: {
        type: 'mq',
        topic: 'webhook.inbound',
        priority: 1,
        publish: async data => {
          published.push(data);
        }
      },
      fetch: async url => {
        if (String(url).includes('/commit')) return jsonResponse({});
        return jsonResponse({
          offset: 0,
          messages: [{ offset: 1, attemptId: 'a1', webhookId: 'w1', body: '{"orderId":"1"}' }]
        });
      }
    });
    await mqInProcess.tick();
    expect(published[0]).to.deep.include({ topic: 'webhook.inbound', payload: { orderId: '1' }, priority: 1 });
    expect(published[0].meta).to.include({ source: 'webhook-bridge', attemptId: 'a1', webhookId: 'w1' });

    const mqCalls = [];
    const mqLocalHttp = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: {
        type: 'mq',
        endpoint: 'http://127.0.0.1:3000/mq',
        topic: 'webhook.inbound'
      },
      fetch: async (url, init = {}) => {
        mqCalls.push({ url, init });
        if (String(url).includes('/commit')) return jsonResponse({});
        if (String(url).startsWith('https://example.com/polling')) {
          return jsonResponse({ offset: 0, messages: [{ offset: 2, body: '{"orderId":"2"}' }] });
        }
        return jsonResponse({ id: 'msg_1' }, true, 200);
      }
    });
    await mqLocalHttp.tick();
    const publishHttp = mqCalls.find(item => String(item.url).includes('/message/publish'));
    expect(publishHttp.url).to.equal('http://127.0.0.1:3000/mq/message/publish');
    expect(JSON.parse(publishHttp.init.body).payload).to.deep.equal({ orderId: '2' });

    const empty = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'http', url: 'http://127.0.0.1/x' },
      fetch: async () => jsonResponse({ offset: 0, messages: [] })
    });
    expect(await empty.tick()).to.deep.equal({ processed: 0 });
  });

  it('fastify-mq 缺少 topic 或 publish/endpoint 时走 onError', async () => {
    const errors = [];
    const missing = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'fastify-mq', topic: 't' },
      onError: error => errors.push(error),
      fetch: async url => {
        if (String(url).includes('/commit')) return jsonResponse({});
        return jsonResponse({ offset: 0, messages: [{ offset: 1, body: '{}' }] });
      }
    });
    const result = await missing.tick();
    expect(result.committed).to.equal(0);
    expect(errors[0].message).to.match(/缺少 endpoint|publish/);
  });

  it('不支持的目标类型走 onError；start/stop 可调用', async () => {
    const errors = [];
    const bridge = new Bridge({
      pollingUrl: 'https://example.com/polling/token',
      apiKey: 'key',
      target: { type: 'nats' },
      interval: 60_000,
      onError: error => errors.push(error),
      fetch: async url => {
        if (String(url).includes('/commit')) return jsonResponse({});
        return jsonResponse({ offset: 0, messages: [{ offset: 1, body: '{}' }] });
      }
    });
    const result = await bridge.tick();
    expect(errors[0].message).to.match(/不支持的转发目标/);
    expect(result.committed).to.equal(0);
    bridge.start();
    bridge.start();
    bridge.stop();
    expect(bridge.timer).to.equal(null);
  });
});
