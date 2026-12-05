# message-broker-retry-topic-loop-validator

验证多级 retry topic 链的循环投递、退避绕过、旧 offset 提交与死信（DLQ）终止条件。

## 本地模型声明

本仓库**不连接任何真实 Kafka / 消息 broker，也不发起任何网络请求**。所有 broker 状态
（topic、retry 链、消息重投、消费位点、offset 提交、DLQ、消费者组、调度时间）全部是
进程内的本地内存模型，由纯函数对输入数据进行推演和审计，进程退出后状态即消失。
代码只依赖 Node.js 内置模块（`node:test`、`node:assert`），零第三方依赖。

运行环境：Node.js 24.16.0（`engines` 声明 `>=20`）。

## 目录结构

- `src/retry-chain.js`：主入口 `evaluateRetryChain`，汇总全部审计结果；同时导出各子能力
- `src/graph.js`：构建重试图、检测未知 next 与 topic 环（迭代式 DFS）
- `src/planner.js`：根据 attempt / backoff 计算每次重投目标、就绪时间与终止条件
- `src/backoff.js`：指数退避计算与退避绕过判定
- `src/offset.js`：旧 offset / 重复 origin offset 提交审计
- `src/cleanup.js`：安全清理（teardown）顺序
- `test/retry-chain.test.js`：`node:test` 覆盖多级重试、环、退避绕过、旧 offset、错误投递与清理

## 输入模型

`evaluateRetryChain(input)` 接收单个对象：

| 字段 | 类型 | 说明 |
| --- | --- | --- |
| `origin` | `string` | 原始业务 topic，重投链起点 |
| `retryChain` | `array` | 多级 retry topic，每项 `{ topic, next?, backoffMs? }`；省略 `next` 时默认链到下一级，末级默认进 DLQ |
| `dlq` | `string` | 死信 topic |
| `attempt` | `number` | 当前已投递次数，从 1 开始 |
| `maxAttempts` | `number` | 最大尝试次数，达到后终止进 DLQ（默认 5） |
| `backoff` | `object` | `{ initialDelayMs, multiplier, maxDelayMs }`，也可用秒字段 `initialDelay` |
| `now` | `number` | 模拟当前时间戳（毫秒），保证重投时间可复现 |
| `observedDeliveries` | `array?` | 观测到的实际重投，用于和规划结果对比 |
| `consumerState` | `object?` / `array?` | 消费者状态与 offset 提交历史 |

`observedDeliveries` 每项形如
`{ from?, target, attempt?, observedDelayMs? }` 或
`{ target, observedAt? }`（用时间戳反推等待时长）。

`consumerState` 形如
`{ topic, partition?, currentConsumedOffset, committedOffsets: [{ offset, at }] }`。

## 计算与检测项

1. **重投目标与终止条件**：`planRedeliveries` 逐级推演，输出每跳
   `{ from, target, attempt, delayMs, readyAt, terminal, reason }`。终止原因包括
   `max-attempts-reached`、`retry-chain-exhausted`、`unknown-next-topic`、`topic-cycle`。
2. **topic 环**：`findTopicCycle` 返回 `{ cyclic, cycle }`，`cycle` 为闭合路径
   （如 `retry.1 -> retry.2 -> retry.1`），含自环。存在环时 `terminates=false`、
   `terminalTopic=null`，消息永远进不了 DLQ；环上的实际重投报 `loop-redelivery`，
   回到 origin 报 `rewind-to-origin`。
3. **退避绕过**：实际等待 `<` 该级指数退避要求时报 `backoff-bypass`；
   retry topic 静态配置的 `backoffMs` 过低报 `backoff-bypass-config`。
4. **旧 offset 提交**：重复提交相同 origin offset 报 `duplicate-origin-offset-commit`；
   提交位点回退或落后于已消费位点报 `stale-offset-commit`。
   纯判定函数 `isStaleOffsetCommit(previous, submitted, consumed)` 可单独使用。
5. **错误投递**：目标错误、目标不在链上、提前进 DLQ 等进入结果中的 `misdeliveries`。

所有违规带 `severity`（`critical` / `warning`），顶层 `valid` 仅在无任何违规且无环时为 `true`。

## 清理顺序

`buildCleanupOrder` 给出防消息丢失、防悬空投递的拆除顺序：

1. `pause-consumers` 暂停 origin 与全部 retry 消费者
2. `drain-inflight` 等待在途消息处理完成
3. `commit-final-offsets` 先提交最终 offset 再删 topic
4. `retain-and-verify-dlq` 保留并核对 DLQ 终态消息
5. `delete-retry-topics` 从末级到一级逆序删除 retry topic
6. `delete-origin-topic` 最后删除 origin
7. `release-resources` 释放消费者组、生产者、调度器、监控等本地资源

## 用法示例

```js
import { evaluateRetryChain } from "./src/retry-chain.js";

const result = evaluateRetryChain({
  origin: "orders.created",
  retryChain: [
    { topic: "orders.created.retry.1" },
    { topic: "orders.created.retry.2", next: "orders.created.retry.1" },
  ],
  dlq: "orders.created.dlq",
  attempt: 1,
  maxAttempts: 3,
  backoff: { initialDelayMs: 1000, multiplier: 2, maxDelayMs: 30000 },
  now: 1_000_000,
  observedDeliveries: [
    { target: "orders.created.retry.1", attempt: 2, observedDelayMs: 50 },
  ],
  consumerState: {
    topic: "orders.created",
    currentConsumedOffset: 12,
    committedOffsets: [{ offset: 10, at: 1 }, { offset: 10, at: 2 }],
  },
});

console.log(result.cyclic);                            // true，存在环，消息无法进入 DLQ
// 环上无规划跳数，退避绕过只在非环链路上检测；本示例输出：
// loop-redelivery、stale-offset-commit、duplicate-origin-offset-commit
console.log(result.violations.map((v) => v.code));
```

## 运行测试

```bash
node --test
# 或
npm test
```

当前共 18 个测试、5 个分组，覆盖：多级重试规划与 DLQ 终止、topic 环（含自环与
`loop-redelivery`）、退避绕过（延迟值与时间戳两种输入）、重复 / 回退 offset 提交、
错误投递分类以及清理顺序。
