import { describe, it } from "node:test";
import assert from "node:assert/strict";

import {
  evaluateRetryChain,
  planRedeliveries,
  findTopicCycle,
  computeBackoffMs,
  isBackoffBypassed,
  isStaleOffsetCommit,
  auditOffsetCommits,
  auditObservedDeliveries,
  auditBackoffConfig,
  buildCleanupOrder,
} from "../src/retry-chain.js";

const baseBackoff = { initialDelayMs: 1000, multiplier: 2, maxDelayMs: 30_000 };

const multilevelInput = {
  origin: "orders.created",
  retryChain: [
    { topic: "orders.created.retry.1" },
    { topic: "orders.created.retry.2" },
  ],
  dlq: "orders.created.dlq",
  attempt: 1,
  maxAttempts: 3,
  backoff: baseBackoff,
  now: 1_000_000,
};

const cyclicInput = {
  origin: "orders.created",
  retryChain: [
    { topic: "orders.created.retry.1" },
    { topic: "orders.created.retry.2", next: "orders.created.retry.1" },
  ],
  dlq: "orders.created.dlq",
  attempt: 1,
  maxAttempts: 3,
  backoff: baseBackoff,
  now: 1_000_000,
};

describe("多级 retry 链规划", () => {
  it("按一级、二级 retry 顺序重投并在 attempt 达限时进入 DLQ", () => {
    const plan = planRedeliveries(multilevelInput);

    assert.equal(plan.terminates, true);
    assert.equal(plan.terminalTopic, "orders.created.dlq");
    assert.equal(plan.terminationReason, "max-attempts-reached");
    assert.deepEqual(
      plan.hops.map((hop) => [hop.from, hop.target, hop.attempt, hop.delayMs, hop.terminal]),
      [
        ["orders.created", "orders.created.retry.1", 2, 1000, false],
        ["orders.created.retry.1", "orders.created.retry.2", 3, 2000, false],
        ["orders.created.retry.2", "orders.created.dlq", 3, 0, true],
      ],
    );
    assert.deepEqual(plan.hops.map((hop) => hop.readyAt), [1_001_000, 1_003_000, 1_003_000]);
  });

  it("retry 链耗尽（无更多 next）时以零延迟落入 DLQ", () => {
    const plan = planRedeliveries({
      ...multilevelInput,
      maxAttempts: 10,
    });

    assert.equal(plan.terminates, true);
    assert.equal(plan.terminationReason, "retry-chain-exhausted");
    const last = plan.hops.at(-1);
    assert.equal(last.target, "orders.created.dlq");
    assert.equal(last.delayMs, 0);
    assert.equal(last.terminal, true);
  });

  it("指数退避受 maxDelayMs 封顶", () => {
    assert.equal(computeBackoffMs(0, baseBackoff), 1000);
    assert.equal(computeBackoffMs(1, baseBackoff), 2000);
    assert.equal(computeBackoffMs(5, baseBackoff), 30_000);
  });
});

describe("topic 环检测", () => {
  it("检测二级 retry 指回一级 retry 形成的多级链环", () => {
    const cycle = findTopicCycle(cyclicInput.origin, cyclicInput.retryChain);

    assert.equal(cycle.cyclic, true);
    assert.deepEqual(cycle.cycle, [
      "orders.created.retry.1",
      "orders.created.retry.2",
      "orders.created.retry.1",
    ]);
  });

  it("存在环时规划器终止且不会产生 DLQ 重投", () => {
    const plan = planRedeliveries(cyclicInput);

    assert.equal(plan.terminates, false);
    assert.equal(plan.terminalTopic, null);
    assert.equal(plan.terminationReason, "topic-cycle");
    assert.equal(plan.hops.length, 0);
  });

  it("检测 retry topic 自环", () => {
    const cycle = findTopicCycle("orders.created", [
      { topic: "orders.created.retry.1", next: "orders.created.retry.1" },
    ]);

    assert.equal(cycle.cyclic, true);
    assert.deepEqual(cycle.cycle, [
      "orders.created.retry.1",
      "orders.created.retry.1",
    ]);
  });

  it("环上的实际重投被标记为 loop-redelivery 且消息永远进不了 DLQ", () => {
    const result = evaluateRetryChain({
      ...cyclicInput,
      observedDeliveries: [
        { from: "orders.created", target: "orders.created.retry.1", attempt: 2 },
        { from: "orders.created.retry.1", target: "orders.created.retry.2", attempt: 3 },
        { from: "orders.created.retry.2", target: "orders.created.retry.1", attempt: 4 },
        { from: "orders.created.retry.1", target: "orders.created.retry.2", attempt: 5 },
      ],
    });

    assert.equal(result.valid, false);
    assert.equal(result.terminates, false);
    assert.equal(result.terminalTopic, null);
    assert.equal(result.cycle.length, 3);
    const loops = result.misdeliveries.filter((item) => item.code === "loop-redelivery");
    assert.equal(loops.length, 4);
    assert.equal(result.misdeliveries.some((item) => item.target === "orders.created.dlq"), false);
  });

  it("重投回到 origin topic 被标记为 rewind-to-origin", () => {
    const { violations } = auditObservedDeliveries(multilevelInput, [
      { from: "orders.created.retry.1", target: "orders.created", attempt: 2, observedDelayMs: 1000 },
    ]);

    assert.ok(violations.some((item) => item.code === "rewind-to-origin"));
  });
});

describe("退避绕过检测", () => {
  it("实际等待小于指数退避时报告 backoff-bypass", () => {
    const { violations } = auditObservedDeliveries(multilevelInput, [
      { target: "orders.created.retry.1", attempt: 2, observedDelayMs: 50 },
      { target: "orders.created.retry.2", attempt: 3, observedDelayMs: 2000 },
    ]);

    const bypass = violations.filter((item) => item.code === "backoff-bypass");
    assert.equal(bypass.length, 1);
    assert.equal(bypass[0].expectedDelayMs, 1000);
    assert.equal(bypass[0].observedDelayMs, 50);
  });

  it("支持用 observedAt 时间戳计算等待时长", () => {
    const { violations } = auditObservedDeliveries(multilevelInput, [
      { target: "orders.created.retry.1", attempt: 2, observedAt: 1_000_800 },
    ]);

    assert.equal(violations.some((item) => item.code === "backoff-bypass"), true);
  });

  it("retry topic 静态配置延迟低于退避要求时报告 backoff-bypass-config", () => {
    const violations = auditBackoffConfig(
      [
        { topic: "orders.created.retry.1", backoffMs: 100 },
        { topic: "orders.created.retry.2", backoffMs: 2000 },
      ],
      baseBackoff,
    );

    assert.equal(violations.length, 1);
    assert.equal(violations[0].code, "backoff-bypass-config");
    assert.equal(violations[0].topic, "orders.created.retry.1");
  });

  it("等待满足或超过退避要求不算绕过", () => {
    assert.equal(isBackoffBypassed(1000, 1000), false);
    assert.equal(isBackoffBypassed(1000, 2000), false);
    assert.equal(isBackoffBypassed(1000, 999), true);
  });
});

describe("旧 offset 提交检测", () => {
  it("消费者重复提交相同的 origin offset 被标记为 critical", () => {
    const violations = auditOffsetCommits({
      topic: "orders.created",
      partition: 0,
      currentConsumedOffset: 12,
      committedOffsets: [
        { offset: 10, at: 1 },
        { offset: 10, at: 2 },
      ],
    });

    const duplicate = violations.find((item) => item.code === "duplicate-origin-offset-commit");
    assert.ok(duplicate);
    assert.equal(duplicate.severity, "critical");
    assert.equal(duplicate.offset, 10);
  });

  it("提交位点回退或落后于消费位点被标记为 stale-offset-commit", () => {
    assert.equal(isStaleOffsetCommit(10, 8, 12), true);
    assert.equal(isStaleOffsetCommit(10, 11, 12), true);
    assert.equal(isStaleOffsetCommit(10, 12, 12), false);

    const violations = auditOffsetCommits({
      topic: "orders.created",
      currentConsumedOffset: 15,
      committedOffsets: [
        { offset: 12, at: 1 },
        { offset: 9, at: 2 },
      ],
    });

    const stale = violations.filter((item) => item.code === "stale-offset-commit");
    assert.ok(stale.length >= 2);
  });

  it("evaluateRetryChain 汇总多个消费者组的 offset 违规", () => {
    const result = evaluateRetryChain({
      ...multilevelInput,
      consumerState: [
        {
          topic: "orders.created",
          currentConsumedOffset: 20,
          committedOffsets: [{ offset: 5, at: 1 }, { offset: 5, at: 2 }],
        },
      ],
    });

    const codes = result.violations.map((item) => item.code);
    assert.ok(codes.includes("duplicate-origin-offset-commit"));
    assert.ok(codes.includes("stale-offset-commit"));
  });
});

describe("错误投递与清理顺序", () => {
  it("错误目标、未知目标和提前进入 DLQ 都进入 misdeliveries", () => {
    const result = evaluateRetryChain({
      ...multilevelInput,
      observedDeliveries: [
        { target: "orders.created.retry.2", attempt: 2, observedDelayMs: 1000 },
        { target: "orders.created.dlq", attempt: 2, observedDelayMs: 2000 },
        { target: "ghost.topic", attempt: 3, observedDelayMs: 0 },
      ],
    });

    const codes = result.misdeliveries.map((item) => item.code);
    assert.ok(codes.includes("wrong-delivery-target"));
    assert.ok(codes.includes("unknown-delivery-target"));
    assert.ok(codes.includes("premature-dlq-delivery"));
  });

  it("清理顺序先暂停消费、提交最终 offset，再逆序删除 retry，最后删除 origin", () => {
    const order = buildCleanupOrder(
      multilevelInput.origin,
      multilevelInput.retryChain,
      multilevelInput.dlq,
    );
    const actions = order.map((item) => item.action);

    assert.deepEqual(actions, [
      "pause-consumers",
      "drain-inflight",
      "commit-final-offsets",
      "retain-and-verify-dlq",
      "delete-retry-topics",
      "delete-origin-topic",
      "release-resources",
    ]);

    const deleteRetry = order.find((item) => item.action === "delete-retry-topics");
    assert.deepEqual(deleteRetry.targets, [
      "orders.created.retry.1",
      "orders.created.retry.2",
    ]);
  });

  it("健康链路的完整评估 valid=true 且带完整 hops 与 cleanupOrder", () => {
    const result = evaluateRetryChain({
      ...multilevelInput,
      observedDeliveries: [
        { target: "orders.created.retry.1", attempt: 2, observedDelayMs: 1000 },
        { target: "orders.created.retry.2", attempt: 3, observedDelayMs: 2000 },
        { target: "orders.created.dlq", attempt: 3, observedDelayMs: 0 },
      ],
      consumerState: {
        topic: "orders.created",
        currentConsumedOffset: 10,
        committedOffsets: [{ offset: 10, at: 1 }],
      },
    });

    assert.equal(result.valid, true);
    assert.equal(result.violations.length, 0);
    assert.equal(result.misdeliveries.length, 0);
    assert.equal(result.hops.length, 3);
    assert.equal(result.cleanupOrder.length, 7);
  });
});
