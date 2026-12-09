"""运行指标与一致性违例收集。"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


class ViolationError(AssertionError):
    """检测到一致性违例（失效读、错误快照、重复回收等）。"""


@dataclass
class Metrics:
    tokens_appended: int = 0
    tokens_committed: int = 0
    tokens_read: int = 0
    compaction_runs: int = 0
    compaction_aborted: int = 0
    blocks_copied: int = 0
    blocks_reclaimed: int = 0
    requests_started: int = 0
    requests_finished: int = 0
    requests_cancelled: int = 0
    double_release_attempts: int = 0
    max_pause_ns: int = 0
    max_publish_ns: int = 0
    max_used_blocks: int = 0
    violations: list[str] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def add(self, **deltas: int) -> None:
        with self._lock:
            for key, value in deltas.items():
                setattr(self, key, getattr(self, key) + value)

    def record_pause(self, pause_ns: int) -> None:
        with self._lock:
            if pause_ns > self.max_pause_ns:
                self.max_pause_ns = pause_ns

    def record_publish(self, critical_ns: int) -> None:
        with self._lock:
            if critical_ns > self.max_publish_ns:
                self.max_publish_ns = critical_ns

    def record_used(self, used: int) -> None:
        with self._lock:
            if used > self.max_used_blocks:
                self.max_used_blocks = used

    def violation(self, message: str) -> None:
        with self._lock:
            self.violations.append(message)
        raise ViolationError(message)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {
                key: getattr(self, key)
                for key in (
                    "tokens_appended",
                    "tokens_committed",
                    "tokens_read",
                    "compaction_runs",
                    "compaction_aborted",
                    "blocks_copied",
                    "blocks_reclaimed",
                    "requests_started",
                    "requests_finished",
                    "requests_cancelled",
                    "double_release_attempts",
                    "max_pause_ns",
                    "max_publish_ns",
                    "max_used_blocks",
                )
            }
