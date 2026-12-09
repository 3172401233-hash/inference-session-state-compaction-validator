"""KV 会话状态压缩管理器。

子模块：
    pool      固定预算 block pool，引用计数 + 状态机
    snapshot  不可代会话快照，pin 计数保证活动请求始终读到有效 block
    manager   block 管理器：分配/快照/回收/审计
    request   请求生命周期：写、提交、取消，清理恰好一次
    compactor 后台压缩线程：RCU 式拷贝 + O(1) 指针发布
    metrics   指标与一致性违例收集
"""

from .pool import ALIVE, FREE, BlockPool, OutOfBlocksError
from .snapshot import SessionSnapshot
from .manager import BlockManager
from .request import Request, RequestState
from .compactor import Compactor, CompactionStats
from .metrics import Metrics, ViolationError

__all__ = [
    "BlockPool",
    "ALIVE",
    "FREE",
    "OutOfBlocksError",
    "SessionSnapshot",
    "BlockManager",
    "Request",
    "RequestState",
    "Compactor",
    "CompactionStats",
    "Metrics",
    "ViolationError",
]
