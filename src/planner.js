import { computeBackoffMs } from "./backoff.js";
import { buildRetryGraph, findTopicCycle } from "./graph.js";

const DEFAULT_MAX_ATTEMPTS = 5;
const MAX_HOPS = 1000;

export function planRedeliveries(input) {
  if (input === null || typeof input !== "object") {
    throw new TypeError("input 必须是对象");
  }

  const { origin, retryChain, dlq, backoff, now = Date.now() } = input;
  const attempt = input.attempt ?? 1;
  const maxAttempts = input.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;

  if (typeof dlq !== "string" || dlq.length === 0) {
    throw new TypeError("dlq 必须是非空字符串");
  }
  if (backoff === null || typeof backoff !== "object") {
    throw new TypeError("backoff 必须是对象");
  }
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new TypeError("attempt 必须是 >= 1 的整数");
  }
  if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
    throw new TypeError("maxAttempts 必须是 >= 1 的整数");
  }
  if (!Number.isFinite(now) || now < 0) {
    throw new TypeError("now 必须是非负有限数");
  }

  const nodes = buildRetryGraph(origin, retryChain);
  const cycle = findTopicCycle(origin, retryChain);
  const hops = [];

  if (cycle.cyclic) {
    return {
      cyclic: true,
      terminates: false,
      terminalTopic: null,
      terminationReason: "topic-cycle",
      hops,
      cycle: cycle.cycle,
    };
  }

  let current = origin;
  let nextAttempt = attempt;
  let readyAt = now;

  for (let guard = 0; guard < MAX_HOPS; guard += 1) {
    const node = nodes.get(current);

    if (nextAttempt >= maxAttempts) {
      hops.push({
        from: current,
        target: dlq,
        attempt: nextAttempt,
        delayMs: 0,
        readyAt,
        terminal: true,
        reason: "max-attempts-reached",
      });
      return {
        cyclic: false,
        terminates: true,
        terminalTopic: dlq,
        terminationReason: "max-attempts-reached",
        hops,
        cycle: [],
      };
    }

    if (node.next === null || !nodes.has(node.next)) {
      hops.push({
        from: current,
        target: dlq,
        attempt: nextAttempt,
        delayMs: 0,
        readyAt,
        terminal: true,
        reason: node.next === null ? "retry-chain-exhausted" : "unknown-next-topic",
      });
      return {
        cyclic: false,
        terminates: node.next === null,
        terminalTopic: dlq,
        terminationReason: node.next === null ? "retry-chain-exhausted" : "unknown-next-topic",
        hops,
        cycle: [],
      };
    }

    const delayMs = computeBackoffMs(guard, backoff);
    readyAt += delayMs;
    nextAttempt += 1;
    hops.push({
      from: current,
      target: node.next,
      attempt: nextAttempt,
      delayMs,
      readyAt,
      terminal: false,
      reason: "retry",
    });
    current = node.next;
  }

  throw new Error("重投规划超出最大跳数，疑似存在未检测到的环");
}
