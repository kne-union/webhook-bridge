# webhook-bridge

### 描述

内网转发器：从 Polling Endpoint 拉取消息并转发到 HTTP / Kafka REST Proxy / RabbitMQ Management / @kne/fastify-mq

### 关键词

webhook, bridge, polling, kafka, rabbitmq, fastify-mq

### 安装

```shell
npm i --save @kne/webhook-bridge
```

### 概述

#### 项目概述

`@kne/webhook-bridge` 将 Polling 端点中的消息转发到内网 HTTP 服务、Kafka 或 RabbitMQ。适用于接收方位于内网、无法暴露公网 webhook URL 的场景。转发失败时提交更低的 offset，下一轮重新拉取，实现自动重试。

> **重要**：`kafka` / `rabbitmq` 走 HTTP 接入层（非原生协议）。`mq`/`fastify-mq` 面向**本机**已安装的 [`@kne/fastify-mq`](https://github.com/kne-union/fastify-mq)：同进程注入 `publish`，或请求本机 `http://127.0.0.1:<port>/mq/message/publish`。

#### 主要特性

- 四种转发目标：HTTP、Kafka REST Proxy、RabbitMQ Management API、本机 `@kne/fastify-mq`
- 稳定 consumer ID：多实例可各自维护消费进度
- offset 提交：仅提交最后一条成功消息的 offset，失败消息会被重新拉取
- 定时轮询：间隔可配置，计时器 `unref`，不阻塞进程退出
- 错误回调：转发异常（含非 2xx）通过 `onError` 上报，错误对象带 `status`
- 环境要求：Node.js >= 18（依赖全局 `fetch` / `Buffer`）

#### 安装

```bash
npm install @kne/webhook-bridge
```

#### 基础配置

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

#### 转发目标类型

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


### 示例

### API

#### Bridge

Polling 消息转发器。

##### 构造参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
|---|---|---|---|---|
| `pollingUrl` | string | 是 | - | Polling 拉取地址 |
| `apiKey` | string | 是 | - | 拉取与提交 offset 使用的 API Key，写入 `x-webhook-api-key` 请求头 |
| `consumerId` | string | 否 | `bridge-default` | 稳定消费者 ID |
| `target` | object | 是 | - | 转发目标配置，见下表 |
| `batchSize` | number | 否 | `100` | 每批拉取条数 |
| `interval` | number | 否 | `1000` | 轮询间隔（毫秒） |
| `fetch` | function | 否 | `globalThis.fetch` | 自定义 fetch 实现 |
| `onError` | function | 否 | 空函数 | 错误回调 |

##### target 配置

| 字段 | 适用类型 | 说明 |
|---|---|---|
| `type` | 全部 | `http` / `kafka` / `rabbitmq` / `mq` / `fastify-mq` |
| `url` | http | 目标 HTTP 地址 |
| `headers` | http / mq | 附加请求头（mq 可用于鉴权） |
| `endpoint` | kafka / rabbitmq / mq | REST Proxy、Management API，或**本机** fastify-mq 前缀（如 `http://127.0.0.1:3000/mq`） |
| `topic` | kafka / mq | Kafka topic 或 fastify-mq topic |
| `exchange` | rabbitmq | exchange 名称 |
| `routingKey` | rabbitmq | 路由键，默认空字符串 |
| `publish` | mq | 同进程发布函数 `(body) => Promise`；优先于 HTTP `endpoint` |
| `publishPath` | mq | HTTP 发布路径，默认 `/message/publish` |
| `priority` / `maxRetries` / `traceId` / `executeAt` / `meta` | mq | 透传到 `@kne/fastify-mq` publish body |

##### 方法说明

| 方法名 | 参数 | 返回值 | 说明 |
|---|---|---|---|
| `poll` | 无 | `Promise<{ messages, offset }>` | 按 `consumerId` 与 `batchSize` 拉取一批消息 |
| `forward` | `(message)` | `Promise<boolean>` | 转发单条消息到目标，成功返回 `true` |
| `tick` | 无 | `Promise<{ processed, committed, commitFailed? }>` | 拉取、转发并提交最后成功的 offset；commit 非 2xx 时调用 `onError` 并带 `commitFailed: true` |
| `start` | 无 | void | 启动定时轮询，重复调用无效 |
| `stop` | 无 | void | 停止定时轮询 |

#### 命令行参数

| 参数 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `--polling-url` | `POLLING_URL` | - | Polling 拉取地址，必填 |
| `--api-key` | `API_KEY` | - | API Key |
| `--consumer-id` | `CONSUMER_ID` | `bridge-default` | 消费者 ID |
| `--target-type` | `TARGET_TYPE` | `http` | 目标类型 |
| `--target-url` | `TARGET_URL` | - | HTTP 目标地址 |
| `--target-endpoint` | `TARGET_ENDPOINT` | - | Kafka / RabbitMQ / fastify-mq API 地址 |
| `--topic` | `TOPIC` | - | Kafka / fastify-mq topic |
| `--exchange` | `EXCHANGE` | - | RabbitMQ exchange |
| `--routing-key` | `ROUTING_KEY` | - | RabbitMQ routing key |
| `--publish-path` | `PUBLISH_PATH` | `/message/publish` | fastify-mq 发布路径 |
| | `TARGET_HEADERS` | - | JSON 对象字符串，附加到目标请求头 |
| `--interval` | `INTERVAL` | `1000` | 轮询间隔（毫秒） |

#### 重试语义

`tick` 从拉取响应中的 `offset` 开始逐条转发，遇到失败立即停止，并只提交最后成功消息的 offset。因此下一轮会重新拉取失败及其后的消息，形成至少一次投递语义。消费端应使用消息 ID 去重。
