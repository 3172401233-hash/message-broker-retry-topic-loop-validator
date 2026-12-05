function assertOffset(value, field) {
  if (!Number.isInteger(value) || value < 0) {
    throw new TypeError(`${field} 必须是 >= 0 的整数`);
  }
}

export function isStaleOffsetCommit(previousCommittedOffset, submittedOffset, currentConsumedOffset) {
  assertOffset(previousCommittedOffset, "previousCommittedOffset");
  assertOffset(submittedOffset, "submittedOffset");
  assertOffset(currentConsumedOffset, "currentConsumedOffset");

  return (
    submittedOffset < previousCommittedOffset ||
    submittedOffset < currentConsumedOffset
  );
}

export function auditOffsetCommits(consumerState) {
  if (consumerState === null || typeof consumerState !== "object") {
    throw new TypeError("consumerState 必须是对象");
  }
  if (typeof consumerState.topic !== "string" || consumerState.topic.length === 0) {
    throw new TypeError("consumerState.topic 必须是非空字符串");
  }
  if (!Array.isArray(consumerState.committedOffsets)) {
    throw new TypeError("consumerState.committedOffsets 必须是数组");
  }

  const violations = [];
  const seen = new Map();

  consumerState.committedOffsets.forEach((record, index) => {
    if (record === null || typeof record !== "object") {
      throw new TypeError(`committedOffsets[${index}] 必须是对象`);
    }
    const offset = record.offset ?? record.committedOffset;
    assertOffset(offset, `committedOffsets[${index}].offset`);
    const at = record.at ?? index;

    const previous = seen.get(consumerState.topic);
    const currentConsumedOffset = consumerState.currentConsumedOffset ?? Number.POSITIVE_INFINITY;

    if (previous !== undefined) {
      if (offset === previous.offset) {
        violations.push({
          code: "duplicate-origin-offset-commit",
          severity: "critical",
          topic: consumerState.topic,
          partition: consumerState.partition ?? 0,
          offset,
          at,
          message: `消费者重复提交 origin offset ${offset}，会触发已处理消息的重复消费`,
        });
      } else if (offset < previous.offset) {
        violations.push({
          code: "stale-offset-commit",
          severity: "critical",
          topic: consumerState.topic,
          partition: consumerState.partition ?? 0,
          offset,
          previousOffset: previous.offset,
          at,
          message: `提交的 offset ${offset} 早于已提交的 ${previous.offset}，提交位点发生回退`,
        });
      }
    }

    if (Number.isInteger(currentConsumedOffset) && offset < currentConsumedOffset) {
      violations.push({
        code: "stale-offset-commit",
        severity: "critical",
        topic: consumerState.topic,
        partition: consumerState.partition ?? 0,
        offset,
        currentConsumedOffset,
        at,
        message: `提交的 offset ${offset} 落后于已消费位点 ${currentConsumedOffset}`,
      });
    }

    seen.set(consumerState.topic, { offset, at });
  });

  return violations;
}
