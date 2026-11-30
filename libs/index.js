'use strict';

/**
 * Bridge：从 Polling Endpoint 拉取消息，转发到本地 HTTP / Kafka REST Proxy /
 * RabbitMQ Management API / @kne/fastify-mq（HTTP publish）。
 * 失败时提交更低的 offset，触发下次重复投递（自动重试）。
 */

const parseJsonBody = body => {
  if (body == null || body === '') {
    return {};
  }
  if (typeof body === 'object') {
    return body;
  }
  try {
    return JSON.parse(body);
  } catch {
    return { raw: String(body) };
  }
};

class Bridge {
  constructor(options = {}) {
    this.pollingUrl = options.pollingUrl;
    this.apiKey = options.apiKey;
    this.consumerId = options.consumerId || 'bridge-default';
    // target.type: http | kafka | rabbitmq | mq | fastify-mq
    this.target = options.target;
    this.batchSize = options.batchSize || 100;
    this.interval = options.interval || 1000;
    this.fetchImpl = options.fetch || globalThis.fetch;
    this.timer = null;
    this.onError = options.onError || (() => {});
  }

  /** 拉取一批消息 */
  async poll() {
    const url = `${this.pollingUrl}?consumerId=${encodeURIComponent(this.consumerId)}&batchSize=${this.batchSize}`;
    const response = await this.fetchImpl(url, {
      headers: { 'x-webhook-api-key': this.apiKey }
    });
    if (!response.ok) {
      throw new Error(`Polling 拉取失败: HTTP ${response.status}`);
    }
    return response.json();
  }

  /** 非 2xx 时抛错，带 status，供 tick 回调 onError */
  assertOk(response, label) {
    if (response.ok) {
      return true;
    }
    const error = new Error(`${label}失败: HTTP ${response.status}`);
    error.status = response.status;
    throw error;
  }

  /** 转发单条消息到目标 */
  async forward(message) {
    if (this.target.type === 'http') {
      const response = await this.fetchImpl(this.target.url, {
        method: 'POST',
        headers: Object.assign({}, this.target.headers || {}, {
          'content-type': 'application/json'
        }),
        body: message.body
      });
      return this.assertOk(response, 'HTTP 转发');
    }
    if (this.target.type === 'kafka') {
      // 通过 Kafka REST Proxy 发送（非原生 Kafka 协议）
      const topic = this.target.topic;
      const response = await this.fetchImpl(`${this.target.endpoint}/topics/${topic}`, {
        method: 'POST',
        headers: { 'content-type': 'application/vnd.kafka.json.v2+json' },
        body: JSON.stringify({ records: [{ value: JSON.parse(message.body) }] })
      });
      return this.assertOk(response, 'Kafka REST Proxy 转发');
    }
    if (this.target.type === 'rabbitmq') {
      // 通过 RabbitMQ Management HTTP API 发布（需启用 management 插件）
      const response = await this.fetchImpl(`${this.target.endpoint}/api/exchanges/%2F/${this.target.exchange}/publish`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          routing_key: this.target.routingKey || '',
          payload: Buffer.from(message.body).toString('base64'),
          payload_encoding: 'base64'
        })
      });
      return this.assertOk(response, 'RabbitMQ Management 转发');
    }
    if (this.target.type === 'mq' || this.target.type === 'fastify-mq') {
      // 本机 @kne/fastify-mq：优先同进程注入 publish；否则打本机 HTTP（如 127.0.0.1:3000/mq）
      if (!this.target.topic) {
        throw new Error('fastify-mq 目标缺少 topic');
      }
      const body = {
        topic: this.target.topic,
        payload: parseJsonBody(message.body),
        meta: Object.assign(
          {
            source: 'webhook-bridge',
            attemptId: message.attemptId,
            webhookId: message.webhookId,
            offset: message.offset
          },
          this.target.meta || {}
        )
      };
      if (this.target.priority != null) body.priority = this.target.priority;
      if (this.target.maxRetries != null) body.maxRetries = this.target.maxRetries;
      if (this.target.traceId != null) body.traceId = this.target.traceId;
      if (this.target.executeAt != null) body.executeAt = this.target.executeAt;

      if (typeof this.target.publish === 'function') {
        // 同进程：传入 fastify.mq.services.message.publish（或兼容包装）
        await this.target.publish(body);
        return true;
      }

      if (!this.target.endpoint) {
        throw new Error('fastify-mq 目标缺少 endpoint（本机前缀，如 http://127.0.0.1:3000/mq）或 publish 函数');
      }
      const endpoint = String(this.target.endpoint).replace(/\/$/, '');
      const publishPath = this.target.publishPath || '/message/publish';
      const response = await this.fetchImpl(`${endpoint}${publishPath.startsWith('/') ? publishPath : `/${publishPath}`}`, {
        method: 'POST',
        headers: Object.assign({}, this.target.headers || {}, {
          'content-type': 'application/json'
        }),
        body: JSON.stringify(body)
      });
      return this.assertOk(response, '@kne/fastify-mq 转发');
    }
    throw new Error(`不支持的转发目标: ${this.target.type}`);
  }

  /** 一轮：拉取 -> 转发 -> 提交 offset */
  async tick() {
    const batch = await this.poll();
    if (!batch.messages || batch.messages.length === 0) {
      return { processed: 0 };
    }
    let lastSuccessOffset = batch.offset;
    for (const message of batch.messages) {
      try {
        await this.forward(message);
        lastSuccessOffset = message.offset;
      } catch (error) {
        this.onError(error);
        break;
      }
    }
    // 提交最后成功的 offset；失败的 offset 会被重新拉取
    const commitUrl = `${this.pollingUrl}/commit`;
    const commitResponse = await this.fetchImpl(commitUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-webhook-api-key': this.apiKey
      },
      body: JSON.stringify({ consumerId: this.consumerId, offset: lastSuccessOffset })
    });
    if (!commitResponse.ok) {
      const error = new Error(`Polling commit 失败: HTTP ${commitResponse.status}`);
      error.status = commitResponse.status;
      error.offset = lastSuccessOffset;
      // 不抛错：at-least-once 下轮会重复拉取；必须 onError 便于排障
      this.onError(error);
      return { processed: lastSuccessOffset - batch.offset, committed: lastSuccessOffset, commitFailed: true };
    }
    return { processed: lastSuccessOffset - batch.offset, committed: lastSuccessOffset };
  }

  start() {
    if (this.timer) return;
    this.timer = setInterval(() => {
      this.tick().catch(error => this.onError(error));
    }, this.interval);
    this.timer.unref?.();
  }

  stop() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}

module.exports = { Bridge };
