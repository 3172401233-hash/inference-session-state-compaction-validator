"""block 管理器：会话快照、分配、发布与回收的一致性核心。

并发模型
========
* 单一 manager 锁保护会话表与快照指针；manager 锁为最外层，
  pool/snapshot 内部锁从不同时嵌套持有，杜绝死锁。
* 压缩的 block 拷贝在 manager 锁外完成，发布只是一次 O(1) 指针交换，
  因此推理请求的停顿被限制在微秒级。
* 活动请求 pin 住不可变快照；旧 generation 的 block 在最后一个 pin
  释放前绝不回收（epoch/RCU 式宽限期）。
"""

from __future__ import annotations

import threading
import time
from collections import defaultdict, deque

from .metrics import Metrics
from .pool import ALIVE, BlockPool, OutOfBlocksError
from .snapshot import SessionSnapshot


class BlockManager:
    def __init__(
        self,
        pool: BlockPool,
        metrics: Metrics | None = None,
    ) -> None:
        self.pool = pool
        self.metrics = metrics or Metrics()
        self._lock = threading.Lock()
        # session_id -> 会话状态
        self._sessions: dict[str, dict] = {}
        # 全部存活/历史快照，供审计与兜底回收
        self._all_snapshots: list[SessionSnapshot] = []
        # 已退役且 pin 归零、等待回收的快照队列（O(1) 回收，避免持锁全扫）
        self._reclaimable: deque[SessionSnapshot] = deque()
        # 活动请求注册表（审计私有尾块引用）：request_id -> Request
        self._active_requests: dict[str, object] = {}
        # 压缩进行中的中转 block（审计引用）
        self._inflight_compaction: set[int] = set()
        # 发布进行中标志：用于把锁等待精确归因到压缩停顿
        self._publish_active = False

    # ------------------------------------------------------------------
    # 锁与停顿测量
    # ------------------------------------------------------------------
    def _acquire(self) -> None:
        if self._lock.acquire(blocking=False):
            return
        start = time.perf_counter_ns()
        self._lock.acquire()
        waited = time.perf_counter_ns() - start
        if waited > 0 and self._publish_active:
            self.metrics.record_pause(waited)

    # ------------------------------------------------------------------
    # 会话与请求附着
    # ------------------------------------------------------------------
    def create_session(self, session_id: str) -> SessionSnapshot:
        self._acquire()
        try:
            if session_id in self._sessions:
                raise ValueError(f"会话 {session_id} 已存在")
            snapshot = self._publish_snapshot(session_id, 0, (), owned_ids=set())
            self._sessions[session_id] = {
                "current": snapshot,
                "generation": 0,
                "writer": None,
            }
            return snapshot
        finally:
            self._lock.release()

    def current_snapshot(self, session_id: str) -> SessionSnapshot:
        self._acquire()
        try:
            return self._sessions[session_id]["current"]
        finally:
            self._lock.release()

    def current_generation(self, session_id: str) -> int:
        self._acquire()
        try:
            return self._sessions[session_id]["generation"]
        finally:
            self._lock.release()

    def delete_session(self, session_id: str) -> None:
        """删除会话；仍被 pin 的快照保留到最后一个请求释放。"""
        self._acquire()
        try:
            session = self._sessions[session_id]
            if session["writer"] is not None:
                raise RuntimeError(
                    f"会话 {session_id} 仍有活动写请求 {session['writer']}"
                )
            self._sessions.pop(session_id)
            current = session["current"]
            if current.mark_retired():
                self._reclaimable.append(current)
                self._drain_reclaimable()
        finally:
            self._lock.release()

    def session_exists(self, session_id: str) -> bool:
        with self._lock:
            return session_id in self._sessions

    def attach(self, session_id: str, request_id: str, write: bool) -> SessionSnapshot:
        """请求附着会话，返回被 pin 的当前快照。"""
        self._acquire()
        try:
            session = self._sessions[session_id]
            if write:
                if session["writer"] is not None:
                    raise RuntimeError(
                        f"会话 {session_id} 已有活动写请求 {session['writer']}"
                    )
                session["writer"] = request_id
            snapshot = session["current"].pin()
            self.metrics.add(requests_started=1)
            return snapshot
        finally:
            self._lock.release()

    def register_request(self, request) -> None:
        with self._lock:
            self._active_requests[request.request_id] = request

    def unregister_request(self, request_id: str) -> None:
        with self._lock:
            self._active_requests.pop(request_id, None)

    def reserve_check(self, session_id: str, request_id: str) -> None:
        session = self._sessions[session_id]
        if session["writer"] != request_id:
            raise RuntimeError(
                f"请求 {request_id} 不再持有会话 {session_id} 的写预留"
            )

    # ------------------------------------------------------------------
    # block 分配（写请求的私有尾块）
    # ------------------------------------------------------------------
    def alloc_tail_block(self, generation: int):
        """锁外分配：OOM 时先回收可回收快照再重试。

        注意不能在持有 manager 锁时调用本方法，否则回收路径会重入
        manager 锁。锁内场景请直接使用 ``pool.alloc``。
        """
        try:
            block = self.pool.alloc(generation)
        except OutOfBlocksError:
            self._reclaim_due_snapshots()
            block = self.pool.alloc(generation)
        self.metrics.record_used(self.pool.used_count())
        return block

    # ------------------------------------------------------------------
    # 快照发布
    # ------------------------------------------------------------------
    def _publish_snapshot(
        self,
        session_id: str,
        generation: int,
        table: tuple[int, ...],
        owned_ids: set[int],
    ) -> SessionSnapshot:
        """构造快照并接管 block 引用。

        owned_ids 中的 block 由调用方转移所有权（alloc 时的 1 个引用
        直接归快照），其余 block 需要显式 inc_ref。
        """
        for block_id in table:
            if block_id not in owned_ids:
                self.pool.inc_ref(block_id)
        snapshot = SessionSnapshot(session_id, generation, table, self.pool)
        self._all_snapshots.append(snapshot)
        return snapshot

    def reanchor(self, request) -> bool:
        """若请求 pin 的快照已过时，切换到当前 generation。"""
        session = self._sessions[request.session_id]
        current = session["current"]
        if request.snapshot is current:
            return False
        current.pin()
        old = request.snapshot
        request.snapshot = current
        # 尾块为请求独占，把 generation 标记迁移到新版本
        for block in request.tail_blocks:
            block.generation = current.generation
        self._release_snapshot_pin(old)
        return True

    def _release_snapshot_pin(self, snapshot: SessionSnapshot) -> None:
        if snapshot.unpin():
            self._reclaimable.append(snapshot)
            self._drain_reclaimable()

    def commit(self, request) -> SessionSnapshot:
        """提交写请求的尾块，发布新一代快照。"""
        self._acquire()
        critical_start = time.perf_counter_ns()
        self._publish_active = True
        try:
            session = self._sessions[request.session_id]
            self.reserve_check(request.session_id, request.request_id)
            self.reanchor(request)
            current = session["current"]
            tail_ids = tuple(block.block_id for block in request.tail_blocks)
            owned = set(tail_ids)
            table = tuple(current.table) + tail_ids
            new_generation = session["generation"] + 1
            new_snapshot = self._publish_snapshot(
                request.session_id, new_generation, table, owned
            )
            # 独占尾块随发布进入新版本 generation
            for block in request.tail_blocks:
                block.generation = new_generation
            # 请求的 pin 从旧当前快照迁移到新快照
            new_snapshot.pin()
            self._release_snapshot_pin(request.snapshot)
            request.snapshot = new_snapshot
            session["current"] = new_snapshot
            session["generation"] = new_generation
            if current.mark_retired():
                self._reclaimable.append(current)
                self._drain_reclaimable()
            self.metrics.add(
                tokens_committed=request.pending_tokens,
            )
            self.metrics.record_used(self.pool.used_count())
            return new_snapshot
        finally:
            self._publish_active = False
            self.metrics.record_pause(time.perf_counter_ns() - critical_start)
            self.metrics.record_publish(time.perf_counter_ns() - critical_start)
            self._lock.release()

    def release_writer(self, session_id: str, request_id: str) -> None:
        self._acquire()
        try:
            session = self._sessions[session_id]
            if session["writer"] == request_id:
                session["writer"] = None
        finally:
            self._lock.release()

    def release_request(self, request) -> None:
        """请求结束/取消的统一清理入口，幂等且恰好一次。"""
        self._acquire()
        try:
            session = self._sessions[request.session_id]
            if session["writer"] == request.request_id:
                session["writer"] = None
            self._release_snapshot_pin(request.snapshot)
            self._active_requests.pop(request.request_id, None)
        finally:
            self._lock.release()

    def _reclaim_due_snapshots(self) -> int:
        return self._drain_reclaimable()

    def _drain_reclaimable(self) -> int:
        reclaimed_total = 0
        while self._reclaimable:
            snapshot = self._reclaimable.popleft()
            if not snapshot.reclaimed:
                reclaimed_total += snapshot.reclaim()
        if reclaimed_total:
            self.metrics.add(blocks_reclaimed=reclaimed_total)
        return reclaimed_total

    # ------------------------------------------------------------------
    # 压缩
    # ------------------------------------------------------------------
    def compact_prepare(self, session_id: str) -> SessionSnapshot | None:
        """挑选压缩源；空会话或有活动写请求时跳过。"""
        self._acquire()
        try:
            session = self._sessions.get(session_id)
            if session is None:
                return None
            if session["writer"] is not None:
                return None
            snapshot = session["current"]
            if not snapshot.table:
                return None
            # pin 住源快照，使锁外拷贝期间旧 block 绝不被回收
            snapshot.pin()
            self._inflight_compaction.update(snapshot.table)
            return snapshot
        finally:
            self._lock.release()

    def release_compaction_source(self, snapshot: SessionSnapshot) -> None:
        """压缩中止/结束后释放源快照的压缩 pin 与中转登记。"""
        with self._lock:
            self._inflight_compaction.difference_update(snapshot.table)
            self._release_snapshot_pin(snapshot)

    def compact_publish(
        self,
        session_id: str,
        old_snapshot: SessionSnapshot,
        new_block_ids: tuple[int, ...],
    ) -> bool:
        """发布压缩后的新快照；并发提交会使发布中止并返回 False。"""
        self._acquire()
        critical_start = time.perf_counter_ns()
        self._publish_active = True
        try:
            session = self._sessions.get(session_id)
            if session is None:
                return False
            # 拷贝期间若有写请求提交，generation 已前进，丢弃本次压缩
            if session["current"] is not old_snapshot:
                return False
            new_generation = session["generation"] + 1
            owned = set(new_block_ids)
            self._inflight_compaction.difference_update(old_snapshot.table)
            self._inflight_compaction.update(new_block_ids)
            new_snapshot = self._publish_snapshot(
                session_id, new_generation, tuple(new_block_ids), owned
            )
            for block_id in new_block_ids:
                self.pool.get(block_id).generation = new_generation
            session["current"] = new_snapshot
            session["generation"] = new_generation
            self._inflight_compaction.difference_update(new_block_ids)
            if old_snapshot.mark_retired():
                self._reclaimable.append(old_snapshot)
            self._release_snapshot_pin(old_snapshot)
            self._drain_reclaimable()
            self.metrics.record_used(self.pool.used_count())
            return True
        finally:
            self._publish_active = False
            self.metrics.record_pause(time.perf_counter_ns() - critical_start)
            self.metrics.record_publish(time.perf_counter_ns() - critical_start)
            self._lock.release()

    def free_blocks(self, block_ids: tuple[int, ...]) -> None:
        """压缩中止时释放中转 block。"""
        for block_id in block_ids:
            self.pool.dec_ref(block_id)

    # ------------------------------------------------------------------
    # 审计
    # ------------------------------------------------------------------
    def audit(self) -> None:
        self.pool.audit()
        self._acquire()
        try:
            ref_owners: dict[int, int] = defaultdict(int)
            for snapshot in self._all_snapshots:
                if snapshot.reclaimed:
                    if snapshot.pin_count != 0:
                        raise AssertionError(
                            f"已回收快照 gen={snapshot.generation} 仍有 pin"
                        )
                    continue
                for block_id in snapshot.table:
                    block = self.pool.get(block_id)
                    if block.state != ALIVE:
                        raise AssertionError(
                            f"快照 gen={snapshot.generation} 引用失效 block "
                            f"{block_id}"
                        )
                    ref_owners[block_id] += 1
            for block_id, owners in ref_owners.items():
                block = self.pool.get(block_id)
                extra = 0
                for request in self._active_requests.values():
                    if any(b.block_id == block_id for b in request.tail_blocks):
                        extra += 1
                if block_id in self._inflight_compaction:
                    extra += 1
                if block.refcount != owners + extra:
                    raise AssertionError(
                        f"block {block_id} 引用计数 {block.refcount} "
                        f"!= 快照持有数 {owners} + 临时引用 {extra}"
                    )
            tail_ids: set[int] = set()
            for request in self._active_requests.values():
                for block in request.tail_blocks:
                    if block.block_id in tail_ids:
                        raise AssertionError("尾块被两个请求同时持有")
                    tail_ids.add(block.block_id)
                    if block.state != ALIVE:
                        raise AssertionError("活动请求尾块已失效")
            for session_id, session in self._sessions.items():
                current = session["current"]
                if current.retired or current.reclaimed:
                    raise AssertionError(
                        f"会话 {session_id} 当前快照已退役/回收"
                    )
                if current.generation != session["generation"]:
                    raise AssertionError(
                        f"会话 {session_id} generation 不一致"
                    )
        finally:
            self._lock.release()
