const MS_PER_SECOND = 1000;

export function computeBackoffMs(retryLevel, backoff) {
  if (!Number.isInteger(retryLevel) || retryLevel < 0) {
    throw new TypeError("retryLevel 必须是 >= 0 的整数");
  }
  if (backoff === null || typeof backoff !== "object") {
    throw new TypeError("backoff 必须是对象");
  }

  const initialDelayMs = backoff.initialDelayMs ?? backoff.initialDelay * MS_PER_SECOND;
  if (!Number.isFinite(initialDelayMs) || initialDelayMs < 0) {
    throw new TypeError("initialDelayMs 必须是非负有限数");
  }

  const multiplier = backoff.multiplier ?? 2;
  if (!Number.isFinite(multiplier) || multiplier < 1) {
    throw new TypeError("multiplier 必须是 >= 1 的有限数");
  }

  const maxDelayMs = backoff.maxDelayMs ?? Number.POSITIVE_INFINITY;
  if (maxDelayMs !== Number.POSITIVE_INFINITY && (!Number.isFinite(maxDelayMs) || maxDelayMs < 0)) {
    throw new TypeError("maxDelayMs 必须是非负有限数或 Infinity");
  }

  return Math.min(initialDelayMs * multiplier ** retryLevel, maxDelayMs);
}

export function isBackoffBypassed(expectedDelayMs, observedDelayMs) {
  if (!Number.isFinite(expectedDelayMs) || expectedDelayMs < 0) {
    throw new TypeError("expectedDelayMs 必须是非负有限数");
  }
  if (!Number.isFinite(observedDelayMs) || observedDelayMs < 0) {
    throw new TypeError("observedDelayMs 必须是非负有限数");
  }
  return observedDelayMs < expectedDelayMs;
}
