#!/usr/bin/env node
'use strict';

const { Bridge } = require('./index.js');

const args = process.argv.slice(2);
const getArg = (name, fallback) => {
  const idx = args.indexOf(`--${name}`);
  return idx >= 0 && args[idx + 1] ? args[idx + 1] : fallback;
};

const bridge = new Bridge({
  pollingUrl: getArg('polling-url', process.env.POLLING_URL),
  apiKey: getArg('api-key', process.env.API_KEY),
  consumerId: getArg('consumer-id', process.env.CONSUMER_ID || 'bridge-default'),
  target: {
    type: getArg('target-type', process.env.TARGET_TYPE || 'http'),
    url: getArg('target-url', process.env.TARGET_URL),
    endpoint: getArg('target-endpoint', process.env.TARGET_ENDPOINT),
    topic: getArg('topic', process.env.TOPIC),
    exchange: getArg('exchange', process.env.EXCHANGE),
    routingKey: getArg('routing-key', process.env.ROUTING_KEY),
    publishPath: getArg('publish-path', process.env.PUBLISH_PATH),
    headers: process.env.TARGET_HEADERS ? JSON.parse(process.env.TARGET_HEADERS) : undefined
  },
  interval: Number(getArg('interval', process.env.INTERVAL || 1000)),
  onError: error => console.error('[bridge]', error.message)
});

if (!bridge.pollingUrl) {
  console.error('缺少 --polling-url（或环境变量 POLLING_URL）');
  process.exit(1);
}

bridge.start();
console.log(`[bridge] 已启动，目标: ${bridge.target.type}，轮询间隔: ${bridge.interval}ms`);
