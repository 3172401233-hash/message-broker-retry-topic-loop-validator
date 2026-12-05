function assertTopicName(name, field) {
  if (typeof name !== "string" || name.length === 0) {
    throw new TypeError(`${field} 必须是非空字符串`);
  }
}

export function buildRetryGraph(origin, retryChain) {
  assertTopicName(origin, "origin");
  if (!Array.isArray(retryChain)) {
    throw new TypeError("retryChain 必须是数组");
  }

  const nodes = new Map();
  nodes.set(origin, { name: origin, kind: "origin", next: null, index: -1 });

  retryChain.forEach((entry, index) => {
    if (entry === null || typeof entry !== "object") {
      throw new TypeError(`retryChain[${index}] 必须是对象`);
    }
    assertTopicName(entry.topic, `retryChain[${index}].topic`);
    if (nodes.has(entry.topic)) {
      throw new Error(`retry topic 重复定义: ${entry.topic}`);
    }
    nodes.set(entry.topic, {
      name: entry.topic,
      kind: "retry",
      index,
      next: typeof entry.next === "string" ? entry.next : null,
    });
  });

  if (!nodes.has(origin)) {
    throw new Error(`origin topic 未定义: ${origin}`);
  }

  const originNode = nodes.get(origin);
  const firstRetry = retryChain[0]?.topic ?? null;
  originNode.next = firstRetry;

  retryChain.forEach((entry, index) => {
    const node = nodes.get(entry.topic);
    if (node.next === null) {
      node.next = retryChain[index + 1]?.topic ?? null;
    }
  });

  return nodes;
}

export function findUnknownNextTopics(origin, retryChain) {
  const nodes = buildRetryGraph(origin, retryChain);
  const unknown = [];
  for (const node of nodes.values()) {
    if (node.next !== null && !nodes.has(node.next)) {
      unknown.push({ topic: node.name, next: node.next });
    }
  }
  return unknown;
}

export function findTopicCycle(origin, retryChain) {
  const nodes = buildRetryGraph(origin, retryChain);
  const state = new Map();

  for (const start of nodes.keys()) {
    if (state.get(start) === "done") {
      continue;
    }
    const stack = [{ name: start, moved: false }];

    while (stack.length > 0) {
      const frame = stack[stack.length - 1];
      const node = nodes.get(frame.name);

      if (!frame.moved) {
        state.set(frame.name, "active");
        frame.moved = true;
      }

      if (node.next === null || !nodes.has(node.next)) {
        state.set(frame.name, "done");
        stack.pop();
        continue;
      }

      const nextState = state.get(node.next);
      if (nextState === "active") {
        const startIndex = stack.findIndex((item) => item.name === node.next);
        return {
          cyclic: true,
          cycle: [...stack.slice(startIndex).map((item) => item.name), node.next],
        };
      }
      if (nextState === "done") {
        state.set(frame.name, "done");
        stack.pop();
        continue;
      }
      stack.push({ name: node.next, moved: false });
    }
  }

  return { cyclic: false, cycle: [] };
}
