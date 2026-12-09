"""不可变会话快照（RCU 中的 generation 版本）。

每个快照持有一张逻辑块 -> 物理 block id 的不可变映射，并在发布时对
所有引用 block 增加引用计数。活动请求通过 ``pin`` 持有快照：只要快照
被 pin，它引用的 block 就不可能被回收，从根上消除“读到失效 block”。

生命周期：发布(active) -> 被新版本取代(retired) -> pin 归零 -> 回收。
``reclaim`` 带 once 守卫，重复回收会直接抛出。
"""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .pool import BlockPool


class SessionSnapshot:
    def __init__(
        self,
        session_id: str,
        generation: int,
        table: tuple[int, ...],
        pool: BlockPool,
    ) -> None:
        self.session_id = session_id
        self.generation = generation
        # tuple 保证发布后不可变，杜绝“错误快照发布”。
        self.table: tuple[int, ...] = tuple(table)
        self._pool = pool
        self._pins = 0
        self.retired = False
        self.reclaimed = False
        self._lock = threading.Lock()

    def pin(self) -> "SessionSnapshot":
        with self._lock:
            if self.reclaimed:
                raise AssertionError(
                    f"pin 已回收快照 gen={self.generation} "
                    f"session={self.session_id}"
                )
            if self.retired and self._pins == 0:
                raise AssertionError(
                    f"pin 已退役且无引用的快照 gen={self.generation} "
                    f"session={self.session_id}"
                )
            self._pins += 1
            return self

    def unpin(self) -> bool:
        """释放一次 pin；返回 True 表示调用方应在 manager 锁内回收。"""
        with self._lock:
            if self._pins <= 0:
                raise AssertionError(
                    f"unpin 计数下溢 gen={self.generation} "
                    f"session={self.session_id}"
                )
            self._pins -= 1
            return self._pins == 0 and self.retired and not self.reclaimed

    def mark_retired(self) -> bool:
        """标记为旧版本；返回 True 表示已无 pin，可立即回收。"""
        with self._lock:
            self.retired = True
            return self._pins == 0 and not self.reclaimed

    def reclaim(self) -> int:
        """释放本快照持有的全部 block 引用，返回释放的 block 数。"""
        with self._lock:
            if self.reclaimed:
                raise AssertionError(
                    f"快照 gen={self.generation} 被重复回收"
                )
            self.reclaimed = True
        count = 0
        for block_id in self.table:
            self._pool.dec_ref(block_id)
            count += 1
        return count

    @property
    def pin_count(self) -> int:
        with self._lock:
            return self._pins

    def checksum(self) -> int:
        # 不可变表 + 内容校验和：发布后任何篡改都会在审计中暴露。
        total = 0
        for index, block_id in enumerate(self.table):
            block = self._pool.get(block_id)
            total = (
                total
 + hash((index, block_id, bytes(block.content), block.generation))
            ) & 0xFFFFFFFF
        return total

    def __repr__(self) -> str:
        return (
            f"SessionSnapshot(session={self.session_id}, gen={self.generation}, "
            f"blocks={len(self.table)}, pins={self.pin_count}, "
            f"retired={self.retired}, reclaimed={self.reclaimed})"
        )
