export function buildCleanupOrder(origin, retryChain, dlq) {
  if (typeof origin !== "string" || origin.length === 0) {
    throw new TypeError("origin 必须是非空字符串");
  }
  if (!Array.isArray(retryChain)) {
    throw new TypeError("retryChain 必须是数组");
  }
  if (typeof dlq !== "string" || dlq.length === 0) {
    throw new TypeError("dlq 必须是非空字符串");
  }

  const retryTopics = retryChain.map((entry) => entry.topic);

  return [
    {
      step: 1,
      action: "pause-consumers",
      targets: [origin, ...retryTopics],
      reason: "暂停 origin 与全部 retry 消费者，停止拉取新消息，避免清理期间产生新的重投",
    },
    {
      step: 2,
      action: "drain-inflight",
      targets: [origin, ...retryTopics],
      reason: "等待在途消息处理完成，确认没有尚未落盘的重投或提交",
    },
    {
      step: 3,
      action: "commit-final-offsets",
      targets: [origin, ...retryTopics],
      reason: "先提交最终 offset 再删除 topic，防止重启后从旧位点重复消费",
    },
    {
      step: 4,
      action: "retain-and-verify-dlq",
      targets: [dlq],
      reason: "保留并核对 DLQ 中的终态消息，确认所有超限消息都已落库后再清理上游",
    },
    {
      step: 5,
      action: "delete-retry-topics",
      targets: retryTopics,
      reason: "按二级到一级的逆序删除 retry topic，先清下游再清上游，避免悬空投递",
    },
    {
      step: 6,
      action: "delete-origin-topic",
      targets: [origin],
      reason: "retry 链全部拆除后再删除 origin，确保没有任何节点仍指向它",
    },
    {
      step: 7,
      action: "release-resources",
      targets: ["consumer-groups", "producers", "scheduler", "metrics"],
      reason: "最后释放消费者组、生产者、重试调度器与监控句柄等本地资源",
    },
  ];
}
