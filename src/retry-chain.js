import { computeBackoffMs, isBackoffBypassed } from "./backoff.js";
import { buildRetryGraph, findTopicCycle, findUnknownNextTopics } from "./graph.js";
import { planRedeliveries } from "./planner.js";
import { auditOffsetCommits, isStaleOffsetCommit } from "./offset.js";
import { buildCleanupOrder } from "./cleanup.js";

export {
  computeBackoffMs,
  isBackoffBypassed,
  buildRetryGraph,
  findTopicCycle,
  findUnknownNextTopics,
  planRedeliveries,
  auditOffsetCommits,
  isStaleOffsetCommit,
  buildCleanupOrder,
};

export function auditBackoffConfig(retryChain, backoff) {
  const violations = [];
  retryChain.forEach((entry, index) => {
    const configured = entry.backoffMs;
    if (configured === undefined) {
      return;
    }
    const expected = computeBackoffMs(index, backoff);
    if (configured < expected) {
      violations.push({
        code: "backoff-bypass-config",
        severity: "critical",
        topic: entry.topic,
        retryLevel: index,
        configuredDelayMs: configured,
        expectedDelayMs: expected,
        message: `retry topic ${entry.topic} 配置延迟 ${configured}ms 小于指数退避要求的 ${expected}ms`,
      });
    }
  });
  return violations;
}

function resolveObservedDelay(delivery, fallbackNow, baseAt) {
  if (delivery.observedDelayMs !== undefined) {
    return delivery.observedDelayMs;
  }
  if (delivery.observedAt !== undefined) {
    return delivery.observedAt - baseAt;
  }
  if (delivery.at !== undefined) {
    return delivery.at - fallbackNow;
  }
  return null;
}

export function auditObservedDeliveries(input, observedDeliveries) {
  if (!Array.isArray(observedDeliveries)) {
    throw new TypeError("observedDeliveries 必须是数组");
  }

  const plan = planRedeliveries(input);
  const nodes = buildRetryGraph(input.origin, input.retryChain);
  const violations = [];
  const misdeliveries = [];
  const cycleNodeSet = new Set(plan.cycle);
  const baseAt = input.now ?? Date.now();

  const pushViolation = (violation) => {
    violations.push(violation);
    if (
      violation.code === "wrong-delivery-target" ||
      violation.code === "unknown-delivery-target" ||
      violation.code === "premature-dlq-delivery" ||
      violation.code === "loop-redelivery" ||
      violation.code === "rewind-to-origin"
    ) {
      misdeliveries.push(violation);
    }
  };

  observedDeliveries.forEach((delivery, index) => {
    if (delivery === null || typeof delivery !== "object") {
      throw new TypeError(`observedDeliveries[${index}] 必须是对象`);
    }
    const expected = plan.hops[index];

    if (delivery.target === input.origin) {
      pushViolation({
        code: "rewind-to-origin",
        severity: "critical",
        at: index,
        from: delivery.from ?? expected?.from ?? null,
        target: delivery.target,
        message: `第 ${index + 1} 次重投回到 origin topic ${input.origin}，消息在链路中循环`,
      });
    }

    if (plan.cyclic && cycleNodeSet.has(delivery.target)) {
      pushViolation({
        code: "loop-redelivery",
        severity: "critical",
        at: index,
        target: delivery.target,
        cycle: plan.cycle,
        message: `第 ${index + 1} 次重投落入检测到的 topic 环 ${plan.cycle.join(" -> ")}`,
      });
    }

    if (delivery.target !== input.dlq && !nodes.has(delivery.target)) {
      pushViolation({
        code: "unknown-delivery-target",
        severity: "critical",
        at: index,
        target: delivery.target,
        message: `第 ${index + 1} 次重投目标 ${delivery.target} 既不在 retry 链中也不是 DLQ`,
      });
    }

    if (expected) {
      if (delivery.target === input.dlq && expected.target !== input.dlq) {
        pushViolation({
          code: "premature-dlq-delivery",
          severity: "warning",
          at: index,
          target: delivery.target,
          expectedTarget: expected.target,
          message: `第 ${index + 1} 次重投提前进入 DLQ，期望目标应为 ${expected.target}`,
        });
      } else if (delivery.target !== expected.target && delivery.target !== input.origin) {
        pushViolation({
          code: "wrong-delivery-target",
          severity: "critical",
          at: index,
          target: delivery.target,
          expectedTarget: expected.target,
          message: `第 ${index + 1} 次重投目标错误：实际 ${delivery.target}，期望 ${expected.target}`,
        });
      }

      if (delivery.attempt !== undefined && delivery.attempt !== expected.attempt) {
        violations.push({
          code: "attempt-out-of-sequence",
          severity: "warning",
          at: index,
          attempt: delivery.attempt,
          expectedAttempt: expected.attempt,
          message: `第 ${index + 1} 次重投 attempt=${delivery.attempt}，期望 attempt=${expected.attempt}`,
        });
      }

      const observedDelay = resolveObservedDelay(delivery, baseAt, plan.hops[index - 1]?.readyAt ?? baseAt);
      if (observedDelay !== null && isBackoffBypassed(expected.delayMs, observedDelay)) {
        violations.push({
          code: "backoff-bypass",
          severity: "critical",
          at: index,
          target: delivery.target,
          observedDelayMs: observedDelay,
          expectedDelayMs: expected.delayMs,
          message: `第 ${index + 1} 次重投仅等待 ${observedDelay}ms，退避要求 ${expected.delayMs}ms`,
        });
      }
    } else if (!plan.cyclic && delivery.target !== input.dlq) {
      pushViolation({
        code: "wrong-delivery-target",
        severity: "critical",
        at: index,
        target: delivery.target,
        expectedTarget: input.dlq,
        message: `重投次数超过规划上限，消息应已进入 DLQ ${input.dlq}`,
      });
    }
  });

  return { violations, misdeliveries };
}

export function evaluateRetryChain(input) {
  if (input === null || typeof input !== "object") {
    throw new TypeError("input 必须是对象");
  }

  const plan = planRedeliveries(input);
  const violations = [];

  for (const unknown of findUnknownNextTopics(input.origin, input.retryChain)) {
    violations.push({
      code: "unknown-delivery-target",
      severity: "critical",
      topic: unknown.topic,
      target: unknown.next,
      message: `topic ${unknown.topic} 的 next 指向未定义的 ${unknown.next}`,
    });
  }

  violations.push(...auditBackoffConfig(input.retryChain, input.backoff));

  if (input.observedDeliveries) {
    const deliveryAudit = auditObservedDeliveries(input, input.observedDeliveries);
    violations.push(...deliveryAudit.violations);
  }

  if (input.consumerState) {
    const consumerStates = Array.isArray(input.consumerState)
      ? input.consumerState
      : [input.consumerState];
    consumerStates.forEach((state) => {
      violations.push(...auditOffsetCommits(state));
    });
  }

  const misdeliveries = violations.filter((violation) =>
    [
      "wrong-delivery-target",
      "unknown-delivery-target",
      "premature-dlq-delivery",
      "loop-redelivery",
      "rewind-to-origin",
    ].includes(violation.code),
  );

  return {
    cyclic: plan.cyclic,
    valid: violations.length === 0 && !plan.cyclic,
    terminates: plan.terminates,
    terminalTopic: plan.terminalTopic,
    terminationReason: plan.terminationReason,
    cycle: plan.cycle,
    hops: plan.hops,
    violations,
    misdeliveries,
    cleanupOrder: buildCleanupOrder(input.origin, input.retryChain, input.dlq),
  };
}
