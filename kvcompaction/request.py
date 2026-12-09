"""推理请求生命周期。

请求在附着时 pin 住一个不可变快照，之后所有读取都通过该快照定位物理
block——即使后台压缩发布了新 generation，旧 block 仍因 pin 而有效。

清理路径（正常完成、异常、取消、并发取消）汇聚到 ``cleanup`` 一次，
由 once 守卫保证引用恰好释放一次，重复取消只计数、不重复回收。
"""

from __future__ import annotations

import enum
import threading
import time

from .metrics import Metrics
from .pool import ALIVE, Block, BlockPool, OutOfBlocksError
from .snapshot import SessionSnapshot


class RequestState(enum.Enum):
    ACTIVE = "active"
    FINISHED = "finished"
    CANCELLED = "cancelled"


class Request:
    def __init__(
        self,
        request_id: str,
        session_id: str,
        manager,
        write: bool = True,
        metrics: Metrics | None = None,
        alloc_timeout_s: float = 2.0,
    ) -> None:
        self.request_id = request_id
        self.session_id = session_id
        self.manager = manager
        self.pool: BlockPool = manager.pool
        self.metrics = metrics or manager.metrics
        self.alloc_timeout_s = alloc_timeout_s
        self.write = write
        self.snapshot: SessionSnapshot = manager.attach(
            session_id, request_id, write
        )
        manager.register_request(self)
        self.state = RequestState.ACTIVE
        # 写请求的私有尾块（尚未提交到会话快照）
        self.tail_blocks: list[Block] = []
        self.tail_offset = 0
        self.pending_tokens = 0
        self.total_tokens = 0
        self._cleanup_once = threading.Lock()
        self._cleaned = False

    # ------------------------------------------------------------------
    # 写路径
    # ------------------------------------------------------------------
    def append_token(self, token: int) -> None:
        if not self.write:
            raise RuntimeError("只读请求不能 append")
        if self.state != RequestState.ACTIVE:
            raise RuntimeError(f"请求 {self.request_id} 已结束")
        # 压缩可能已发布新版本：写前重新锚定到当前 generation
        self.manager._acquire()
        try:
            self.manager.reserve_check(self.session_id, self.request_id)
            self.manager.reanchor(self)
        finally:
            self.manager._lock.release()

        if self.tail_offset == self.pool.block_size or not self.tail_blocks:
            block = self._alloc_with_retry()
            self.tail_blocks.append(block)
            self.tail_offset = 0
        block = self.tail_blocks[-1]
        self._write_token(block, self.tail_offset, token)
        self.tail_offset += 1
        self.pending_tokens += 1
        self.total_tokens += 1
        self.metrics.add(tokens_appended=1)

    def _alloc_with_retry(self, timeout_s: float | None = None) -> Block:
        """固定预算耗尽时退避等待：压缩迁移或请求结束会释放 block。

        若旧 generation 被长期 pin 导致持续无可用块，超时后抛出，
        由上层判定为容量规划失败，而不是静默破坏一致性。
        """
        deadline = time.monotonic() + (
            timeout_s if timeout_s is not None else self.alloc_timeout_s
        )
        while True:
            try:
                return self.manager.alloc_tail_block(self.snapshot.generation)
            except OutOfBlocksError:
                if time.monotonic() >= deadline:
                    raise
                if self.state != RequestState.ACTIVE:
                    raise RuntimeError(
                        f"请求 {self.request_id} 已结束"
                    )
                time.sleep(0.002)

    @staticmethod
    def _write_token(block: Block, offset: int, token: int) -> None:
        block.content[offset] = token & 0xFF

    def commit(self) -> SessionSnapshot:
        if not self.write:
            raise RuntimeError("只读请求不能 commit")
        if self.state != RequestState.ACTIVE:
            raise RuntimeError(f"请求 {self.request_id} 已结束")
        if self.pending_tokens == 0:
            return self.snapshot
        snapshot = self.manager.commit(self)
        self.tail_blocks = []
        self.tail_offset = 0
        self.pending_tokens = 0
        return snapshot

    # ------------------------------------------------------------------
    # 读路径：通过 pin 住的不可变快照访问，绝不可能读到失效 block
    # ------------------------------------------------------------------
    def read_token(self, logical_position: int, expected_token: int) -> None:
        if self.state != RequestState.ACTIVE:
            raise RuntimeError(f"请求 {self.request_id} 已结束")
        block_size = self.pool.block_size
        index, offset = divmod(logical_position, block_size)
        if index >= len(self.snapshot.table):
            raise IndexError(
                f"逻辑位置 {logical_position} 超出快照 "
                f"gen={self.snapshot.generation}"
            )
        block = self.pool.get(self.snapshot.table[index])
        # 硬校验：block 必须存活且内容与预期一致，任何失效读立即上报
        if block.state != ALIVE:
            self.metrics.violation(
                f"请求 {self.request_id} 读到失效 block {block.block_id}"
            )
        actual = block.content[offset]
        expected = expected_token & 0xFF
        if actual != expected:
            self.metrics.violation(
                f"请求 {self.request_id} 内容不一致: 位置 {logical_position} "
                f"期望 {expected} 实际 {actual} gen={self.snapshot.generation}"
            )
        self.metrics.add(tokens_read=1)

    # ------------------------------------------------------------------
    # 结束 / 取消：统一入口，恰好一次
    # ------------------------------------------------------------------
    def finish(self) -> None:
        self._terminate(RequestState.FINISHED)

    def cancel(self) -> bool:
        """返回 True 表示本次调用真正执行了取消；重复取消返回 False。"""
        return self._terminate(RequestState.CANCELLED)

    def _terminate(self, new_state: RequestState) -> bool:
        if not self._cleanup_once.acquire(blocking=False):
            # 并发/重复取消：清理已在进行，绝不重复释放引用
            self.metrics.add(double_release_attempts=1)
            return False
        try:
            if self.state != RequestState.ACTIVE:
                self.metrics.add(double_release_attempts=1)
                return False
            self.state = new_state
            # 私有尾块从未发布，直接归还 pool
            for block in self.tail_blocks:
                self.pool.dec_ref(block.block_id)
            self.tail_blocks = []
            self.manager.release_request(self)
            self.manager.unregister_request(self.request_id)
            self._cleaned = True
            if new_state == RequestState.FINISHED:
                self.metrics.add(requests_finished=1)
            else:
                self.metrics.add(requests_cancelled=1)
            return True
        finally:
            self._cleanup_once.release()

    @property
    def cleaned(self) -> bool:
        return self._cleaned
