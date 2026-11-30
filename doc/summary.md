### 项目概述

`@kne/webhook-bridge` 将 Polling 端点中的消息转发到内网 HTTP 服务、Kafka 或 RabbitMQ。适用于接收方位于内网、无法暴露公网 webhook URL 的场景。转发失败时提交更低的 offset，下一轮重新拉取，实现自动重试。

> **重要**：`kafka` / `rabbitmq` 走 HTTP 接入层（非原生协议）。`mq`/`fastify-mq` 面向**本机**已安装的 [`@kne/fastify-mq`](https://github.com/kne-union/fastify-mq)：同进程注入 `publish`，或请求本机 `http://127.0.0.1:<port>/mq/message/publish`。

### 主要特性

- 四种转发目标：HTTP、Kafka REST Proxy、RabbitMQ Management API、本机 `@kne/fastify-mq`
- 稳定 consumer ID：多实例可各自维护消费进度
- offset 提交：仅提交最后一条成功消息的 offset，失败消息会被重新拉取
- 定时轮询：间隔可配置，计时器 `unref`，不阻塞进程退出
- 错误回调：转发异常（含非 2xx）通过 `onError` 上报，错误对象带 `status`
- 环境要求：Node.js >= 18（依赖全局 `fetch` / `Buffer`）

### 安装

```bash
npm install @kne/webhook-bridge
```

### 基础配置

```javascript
const { Bridge } = require('@kne/webhook-bridge');

const bridge = new Bridge({
  pollingUrl: 'https://example.com/api/v1/webhook/polling/TOKEN',
  apiKey: 'YOUR_API_KEY',
  consumerId: 'service-a',
  target: { type: 'http', url: 'http://127.0.0.1:8080/hooks' },
  interval: 1000,
  onError: error => console.error(error)
});

bridge.start();
// 停止：bridge.stop()
```

### 转发目标类型

| type | 所需字段 | 说明 |
|---|---|---|
| `http` | `url`、`headers` | 直接 POST 到本地 HTTP 服务 |
| `kafka` | `endpoint`、`topic` | 经 **Kafka REST Proxy** 写入 topic（非原生 Kafka 协议） |
| `rabbitmq` | `endpoint`、`exchange`、`routingKey` | 经 **Management HTTP API** 发布到 exchange（需 management 插件） |
| `mq` / `fastify-mq` | `topic` +（`publish` 或 `endpoint`） | 本机 fastify-mq：同进程用 `publish`；分进程用本机 `endpoint`（如 `http://127.0.0.1:3000/mq`） |

同进程（推荐，bridge 嵌在挂了 fastify-mq 的 Fastify 应用里）：

```javascript
const bridge = new Bridge({
  pollingUrl: 'https://example.com/api/v1/webhook/polling/TOKEN',
  apiKey: 'YOUR_API_KEY',
  target: {
    type: 'mq',
    topic: 'webhook.inbound',
    // 与 @kne/fastify-mq 的 publish(auth, data) 对齐时可包一层
    publish: data => fastify.mq.services.message.publish({}, data)
  }
});
```

本机分进程（CLI / 独立 bridge，打本机 HTTP）：

```javascript
const bridge = new Bridge({
  pollingUrl: 'https://example.com/api/v1/webhook/polling/TOKEN',
  apiKey: 'YOUR_API_KEY',
  target: {
    type: 'mq',
    endpoint: 'http://127.0.0.1:3000/mq',
    topic: 'webhook.inbound'
  }
});
```

命令行启动（参数与环境变量二选一；CLI 场景下 mq 用本机 HTTP）：

```bash
npx webhook-bridge \
  --polling-url https://example.com/api/v1/webhook/polling/TOKEN \
  --api-key YOUR_API_KEY \
  --target-type mq \
  --target-endpoint http://127.0.0.1:3000/mq \
  --topic webhook.inbound
```
