"""固定预算的物理 block pool。

关键约定：
  * pool 容量在构造时确定，alloc 永远不会突破该容量（固定内存预算）。
  * 每个 block 带引用计数与状态机（FREE/ALIVE），inc_ref/free 对非法
    状态转换直接抛出 ``AssertionError``，使双释放、失效引用立刻暴露，
    而不是静默损坏。
  * block 内容由拥有方写入；已发布 block 视为不可变，压缩拷贝在新 block
    上进行，活动请求永远不触碰已被回收的 block。
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field


class OutOfBlocksError(RuntimeError):
    """固定预算耗尽且没有可回收引用时抛出。"""


FREE = 0
ALIVE = 1


@dataclass
class Block:
    block_id: int
    block_size: int
    state: int = FREE
    refcount: int = 0
    generation: int = -1
    # bytearray 让拷贝在 C 层完成；压缩的“搬运成本”由此模拟。
    content: bytearray = field(default=None, repr=False)  # type: ignore[assignment]

    def __post_init__(self) -> None:
        self.content = bytearray(self.block_size)


class BlockPool:
    def __init__(self, capacity: int, block_size: int = 16) -> None:
        if capacity <= 0:
            raise ValueError("capacity 必须为正")
        if block_size <= 0:
            raise ValueError("block_size 必须为正")
        self.capacity = capacity
        self.block_size = block_size
        self._blocks = [Block(i, block_size) for i in range(capacity)]
        self._free_ids = list(range(capacity))
        self._lock = threading.Lock()

    @property
    def lock(self) -> threading.Lock:
        """pool 内部锁；manager 可在同一临界区内组合多个 pool 操作。"""
        return self._lock

    def alloc(self, generation: int) -> Block:
        with self._lock:
            if not self._free_ids:
                raise OutOfBlocksError(
                    f"block pool 预算耗尽: capacity={self.capacity}"
                )
            block_id = self._free_ids.pop()
            block = self._blocks[block_id]
            assert block.state == FREE and block.refcount == 0
            block.state = ALIVE
            block.refcount = 1
            block.generation = generation
            block.content[:] = b"\x00" * self.block_size  # 全量覆写清零
            return block

    def inc_ref(self, block_id: int) -> None:
        with self._lock:
            block = self._blocks[block_id]
            if block.state != ALIVE:
                raise AssertionError(
                    f"inc_ref 失效 block {block_id}: state={block.state}"
                )
            block.refcount += 1

    def dec_ref(self, block_id: int) -> None:
        with self._lock:
            block = self._blocks[block_id]
            if block.state != ALIVE:
                raise AssertionError(
                    f"dec_ref 失效 block {block_id}: state={block.state}"
                )
            if block.refcount <= 0:
                raise AssertionError(f"block {block_id} 引用计数已为 0")
            block.refcount -= 1
            if block.refcount == 0:
                block.state = FREE
                block.generation = -1
                self._free_ids.append(block_id)

    def get(self, block_id: int) -> Block:
        return self._blocks[block_id]

    def free_count(self) -> int:
        with self._lock:
            return len(self._free_ids)

    def used_count(self) -> int:
        with self._lock:
            return self.capacity - len(self._free_ids)

    def audit(self) -> None:
        """全量一致性审计：任何引用/状态错误直接抛出。"""
        with self._lock:
            free_set = set(self._free_ids)
            if len(free_set) != len(self._free_ids):
                raise AssertionError("空闲链表存在重复 block id")
            for block in self._blocks:
                if block.state == FREE:
                    if block.block_id not in free_set:
                        raise AssertionError(
                            f"FREE block {block.block_id} 不在空闲链表"
                        )
                    if block.refcount != 0:
                        raise AssertionError(
                            f"FREE block {block.block_id} 残留引用 {block.refcount}"
                        )
                elif block.state == ALIVE:
                    if block.block_id in free_set:
                        raise AssertionError(
                            f"ALIVE block {block.block_id} 出现在空闲链表"
                        )
                    if block.refcount <= 0:
                        raise AssertionError(
                            f"ALIVE block {block.block_id} 引用计数 {block.refcount}"
                        )
                else:
                    raise AssertionError(
                        f"block {block.block_id} 非法状态 {block.state}"
                    )
            if len(free_set) + sum(
                1 for b in self._blocks if b.state == ALIVE
            ) != self.capacity:
                raise AssertionError("block 数量与容量不一致")
