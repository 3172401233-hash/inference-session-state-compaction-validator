"""后台压缩线程。

压缩流程（RCU）：
  1. 短临界区选取压缩源快照；有活动写请求或空会话则跳过。
  2. 锁外分配新 block 并逐块拷贝（模拟 KV 搬运），活动请求不受影响。
  3. 短临界区发布：generation 未变则指针交换（O(1) 停顿），否则中止，
     精确归还中转 block，不留泄漏引用。

旧 generation 的 block 不立即释放：仍 pin 它的活动请求继续安全读写，
最后一个 pin 释放时才回收。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass

from .metrics import Metrics
from .pool import BlockPool, OutOfBlocksError


@dataclass
class CompactionStats:
    runs: int = 0
    published: int = 0
    aborted: int = 0
    skipped: int = 0
    blocks_copied: int = 0


class Compactor:
    def __init__(
        self,
        manager,
        interval_s: float = 0.01,
        copy_block_delay_s: float = 0.0005,
        free_watermark: float = 0.25,
    ) -> None:
        self.manager = manager
        self.pool: BlockPool = manager.pool
        self.metrics: Metrics = manager.metrics
        self.interval_s = interval_s
        self.copy_block_delay_s = copy_block_delay_s
        # 空闲 block 占比高于该水位时认为无碎片压力，跳过压缩
        self.free_watermark = free_watermark
        self.stats = CompactionStats()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------
    # 线程控制
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("compactor 已在运行")
        self._thread = threading.Thread(
            target=self._loop, name="kv-compactor", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout)
            self._thread = None

    def trigger(self) -> None:
        """唤醒一次压缩（测试用）。"""
        self._wake.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            if self._wake.wait(self.interval_s):
                self._wake.clear()
            if self._stop.is_set():
                break
            # 会话可能在遍历期间被删除，单会话失败不影响压缩线程存活
            for session_id in list(self.manager._sessions.keys()):
                try:
                    self.run_once(session_id)
                except KeyError:
                    continue

    # ------------------------------------------------------------------
    # 单次压缩
    # ------------------------------------------------------------------
    def run_once(self, session_id: str) -> str:
        """对单个会话执行一次压缩，返回 published/aborted/skipped。"""
        free_ratio = self.pool.free_count() / self.pool.capacity
        if free_ratio > self.free_watermark:
            self.stats.skipped += 1
            return "skipped"
        old_snapshot = self.manager.compact_prepare(session_id)
        if old_snapshot is None:
            self.stats.skipped += 1
            return "skipped"
        self.stats.runs += 1
        self.metrics.add(compaction_runs=1)

        new_block_ids: list[int] = []
        try:
            for old_block_id in old_snapshot.table:
                new_block = self.pool.alloc(old_snapshot.generation)
                new_block_ids.append(new_block.block_id)
                old_block = self.pool.get(old_block_id)
                # 锁外搬运：旧 block 被快照 pin 住，不可能失效
                new_block.content[:] = old_block.content
                if self.copy_block_delay_s:
                    # sleep 释放 GIL，与推理线程真正并行
                    time.sleep(self.copy_block_delay_s)
                if bytes(new_block.content) != bytes(old_block.content):
                    self.metrics.violation("压缩拷贝内容不一致")
        except OutOfBlocksError:
            # 固定预算不足：中止并精确归还所有中转 block
            self.manager.free_blocks(tuple(new_block_ids))
            self.manager.release_compaction_source(old_snapshot)
            self.stats.aborted += 1
            self.metrics.add(compaction_aborted=1)
            return "aborted"

        published = self.manager.compact_publish(
            session_id, old_snapshot, tuple(new_block_ids)
        )
        if not published:
            # 拷贝期间 generation 前进：中转 block 未发布，直接归还
            self.manager.free_blocks(tuple(new_block_ids))
            self.manager.release_compaction_source(old_snapshot)
            self.stats.aborted += 1
            self.metrics.add(compaction_aborted=1)
            return "aborted"

        self.stats.published += 1
        self.stats.blocks_copied += len(new_block_ids)
        self.metrics.add(blocks_copied=len(new_block_ids))
        return "published"
