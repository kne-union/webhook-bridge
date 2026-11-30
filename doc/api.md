### Bridge

Polling 消息转发器。

#### 构造参数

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

#### target 配置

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

#### 方法说明

| 方法名 | 参数 | 返回值 | 说明 |
|---|---|---|---|
| `poll` | 无 | `Promise<{ messages, offset }>` | 按 `consumerId` 与 `batchSize` 拉取一批消息 |
| `forward` | `(message)` | `Promise<boolean>` | 转发单条消息到目标，成功返回 `true` |
| `tick` | 无 | `Promise<{ processed, committed, commitFailed? }>` | 拉取、转发并提交最后成功的 offset；commit 非 2xx 时调用 `onError` 并带 `commitFailed: true` |
| `start` | 无 | void | 启动定时轮询，重复调用无效 |
| `stop` | 无 | void | 停止定时轮询 |

### 命令行参数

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

### 重试语义

`tick` 从拉取响应中的 `offset` 开始逐条转发，遇到失败立即停止，并只提交最后成功消息的 offset。因此下一轮会重新拉取失败及其后的消息，形成至少一次投递语义。消费端应使用消息 ID 去重。
