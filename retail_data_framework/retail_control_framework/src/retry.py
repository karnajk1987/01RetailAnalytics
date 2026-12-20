import random
import math
import time
from dataclasses import dataclass

@dataclass(frozen=True)
class RetryConfig:
    max_retries: int = 3
    delay_seconds: float = 2.0
    jitter_seconds: float = 1.0
    max_delay_seconds: float = 30.0

    def __post_init__(self):
        delays = (self.delay_seconds, self.jitter_seconds, self.max_delay_seconds)
        if (type(self.max_retries) is not int or self.max_retries < 0
                or not all(math.isfinite(x) for x in delays)
                or self.delay_seconds < 0 or self.jitter_seconds < 0
                or self.max_delay_seconds <= 0):
            raise ValueError("Invalid retry configuration")

CONFLICTS = {
    "DELTA_CONCURRENT_APPEND", "DELTA_CONCURRENT_DELETE_READ",
    "DELTA_CONCURRENT_DELETE_DELETE", "DELTA_CONCURRENT_WRITE",
    "ConcurrentAppendException", "ConcurrentDeleteReadException",
    "ConcurrentDeleteDeleteException", "ConcurrentWriteException",
}

def is_conflict(exc):
    if type(exc).__name__ in CONFLICTS:
        return True
    for name in ("getCondition", "getErrorClass"):
        method = getattr(exc, name, None)
        try:
            if callable(method) and method() in CONFLICTS:
                return True
        except Exception:
            pass
    try:
        java_error = getattr(exc, "java_exception", None)
        return (java_error is not None
                and java_error.getClass().getSimpleName() in CONFLICTS)
    except Exception:
        return False

def retry(operation, config, name):
    delay = min(config.delay_seconds, config.max_delay_seconds)
    for attempt in range(config.max_retries + 1):
        try:
            return operation()
        except Exception as exc:
            if not is_conflict(exc) or attempt == config.max_retries:
                raise
            wait = delay + random.uniform(0, config.jitter_seconds)
            print(f"{name}: retry {attempt + 1} in {wait:.2f}s")
            time.sleep(wait)
            delay = min(config.max_delay_seconds, delay * 2)
