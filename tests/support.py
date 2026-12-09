"""验证器公共工具：并发工作负载与断言辅助。"""

from __future__ import annotations

import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvcompaction import (  # noqa: E402
    BlockManager,
    BlockPool,
    Compactor,
    Metrics,
    Request,
)


class WorkerError(RuntimeError):
    pass


def make_stack(capacity: int = 128, block_size: int = 8):
    pool = BlockPool(capacity=capacity, block_size=block_size)
    metrics = Metrics()
    manager = BlockManager(pool, metrics)
    return pool, metrics, manager


def seed_session(manager: BlockManager, session_id: str, token_count: int,
                 block_size: int) -> list[int]:
    """同步写入并提交一段已知 token，返回 token 序列。"""
    tokens = [(i % 251) + 1 for i in range(token_count)]
    req = Request(f"seed-{session_id}", session_id, manager, write=True)
    for token in tokens:
        req.append_token(token)
        if req.tail_offset == block_size and req.tail_blocks:
            # 分多次提交，制造多个 generation
            req.commit()
    req.commit()
    req.finish()
    return tokens


def verify_session_content(manager: BlockManager, pool: BlockPool,
                           session_id: str, tokens: list[int]) -> None:
    """通过一个只读请求逐 token 校验当前快照全部内容。"""
    reader = Request(f"verify-{session_id}-{time.perf_counter_ns()}",
                     session_id, manager, write=False)
    try:
        for position, token in enumerate(tokens):
            reader.read_token(position, token)
        block_size = pool.block_size
        expected_blocks = (len(tokens) + block_size - 1) // block_size
        if len(reader.snapshot.table) != expected_blocks:
            raise AssertionError(
                f"{session_id} 快照块数 {len(reader.snapshot.table)} "
                f"!= 预期 {expected_blocks}"
            )
    finally:
        reader.finish()


class Writer(threading.Thread):
    """持续推理写线程：append + 周期性 commit + 会话轮转。

    单个会话的 KV 状态单调增长，真实引擎按会话生命周期回收；因此写线程
    每 ``rotate_after`` 次提交就删除旧会话、开新会话，使工作集始终有界。
    """

    def __init__(self, request_id: str, session_id: str, manager: BlockManager,
                 stop_event: threading.Event, commit_every: int = 16,
                 token_delay_s: float = 0.0001, error_box: list | None = None,
                 rotate_after: int = 8):
        super().__init__(name=request_id, daemon=True)
        self.request_id = request_id
        self.session_id = session_id
        self.manager = manager
        self.stop_event = stop_event
        self.commit_every = commit_every
        self.token_delay_s = token_delay_s
        self.error_box = error_box if error_box is not None else []
        self.tokens: list[int] = []
        self.rotate_after = rotate_after

    def run(self) -> None:
        try:
            counter = 0
            session_seq = 0
            commits = 0
            current_session = (
                f"{self.session_id}-{threading.get_ident()}-{session_seq}"
            )
            self.manager.create_session(current_session)
            request = Request(f"{self.request_id}-{session_seq}",
                              current_session, self.manager, write=True)
            while not self.stop_event.is_set():
                counter += 1
                token = (counter % 251) + 1
                request.append_token(token)
                self.tokens.append(token)
                if counter % self.commit_every == 0:
                    request.commit()
                    commits += 1
                    if commits % self.rotate_after == 0:
                        request.finish()
                        self.manager.delete_session(current_session)
                        session_seq += 1
                        current_session = (
                            f"{self.session_id}-"
                            f"{threading.get_ident()}-{session_seq}"
                        )
                        self.manager.create_session(current_session)
                        request = Request(
                            f"{self.request_id}-{session_seq}",
                            current_session, self.manager, write=True
                        )
                if self.token_delay_s:
                    time.sleep(self.token_delay_s)
            request.commit()
            request.finish()
            self.manager.delete_session(current_session)
        except Exception as exc:  # noqa: BLE001 - 传播给主线程断言
            self.error_box.append(exc)


class Reader(threading.Thread):
    """持续读线程：附着后长期 pin 旧 generation，验证不读到失效 block。"""

    def __init__(self, request_id: str, session_id: str, manager: BlockManager,
                 stop_event: threading.Event, verify_length: int,
                 error_box: list, stride: int = 1):
        super().__init__(name=request_id, daemon=True)
        self.request_id = request_id
        self.session_id = session_id
        self.manager = manager
        self.stop_event = stop_event
        self.verify_length = verify_length
        self.error_box = error_box
        self.stride = stride

    def run(self) -> None:
        try:
            request = Request(self.request_id, self.session_id,
                              self.manager, write=False)
            while not self.stop_event.is_set():
                for position in range(0, self.verify_length, self.stride):
                    request.read_token(position, (position % 251) + 1)
                time.sleep(0.001)
            request.finish()
        except Exception as exc:  # noqa: BLE001
            self.error_box.append(exc)


class BurstCanceller(threading.Thread):
    """突发取消线程：不断创建请求并在随机时刻取消，含重复取消。"""

    def __init__(self, manager: BlockManager, stop_event: threading.Event,
                 error_box: list, burst_size: int = 40):
        super().__init__(name="burst-canceller", daemon=True)
        self.manager = manager
        self.stop_event = stop_event
        self.error_box = error_box
        self.burst_size = burst_size
        self.cancelled = 0

    def run(self) -> None:
        try:
            seq = 0
            while not self.stop_event.is_set():
                requests: list[Request] = []
                session_ids: list[str] = []
                for _ in range(self.burst_size):
                    seq += 1
                    rid = f"burst-{seq}-{time.perf_counter_ns()}"
                    session_id = f"s-burst-{threading.get_ident()}-{seq}"
                    self.manager.create_session(session_id)
                    session_ids.append(session_id)
                    request = Request(rid, session_id, self.manager, write=True)
                    for token_index in range((seq % 12) + 1):
                        request.append_token(token_index + 1)
                    requests.append(request)
                for request in requests:
                    first = request.cancel()
                    if first:
                        self.cancelled += 1
                    # 重复取消必须安全且不再释放引用
                    again = request.cancel()
                    if again:
                        raise AssertionError("重复 cancel 不应返回 True")
                    if request.state.name != "CANCELLED":
                        raise AssertionError("取消状态不正确")
                for sid in session_ids:
                    self.manager.delete_session(sid)
                time.sleep(0.005)
        except Exception as exc:  # noqa: BLE001
            self.error_box.append(exc)


def assert_no_worker_errors(error_box: list) -> None:
    if error_box:
        raise WorkerError(
            "工作线程异常: " + "; ".join(repr(e) for e in error_box)
        ) from error_box[0]


def run_compactor(manager: BlockManager, duration_s: float,
                  interval_s: float = 0.005,
                  copy_block_delay_s: float = 0.0002) -> Compactor:
    compactor = Compactor(
        manager,
        interval_s=interval_s,
        copy_block_delay_s=copy_block_delay_s,
    )
    compactor.start()
    return compactor
