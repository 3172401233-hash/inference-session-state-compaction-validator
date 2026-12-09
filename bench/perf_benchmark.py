"""性能门禁：压缩停顿 <= 50ms，吞吐下降 <= 10%，内存受固定预算限制。

两部分测量，分别隔离不同噪声源：
  1. 临界区微基准：在高并发锁竞争下直接计时 commit/compact_publish 的
     持锁区间，得到压缩给请求带来的真实停顿。
  2. 稳态吞吐：单长会话 + 单写者 + 多读者持续推理，压缩组与等强度后台
     占位的基线组交替多轮，取中位数对比，保证对照公平。

运行: python3 bench/perf_benchmark.py
退出码 0 表示全部门禁通过。
"""

from __future__ import annotations

import os
import statistics
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvcompaction import BlockManager, BlockPool, Compactor, Request


PAUSE_LIMIT_NS = 50_000_000          # 50 ms
THROUGHPUT_REGRESSION_LIMIT = 0.10   # 10%
CAPACITY = 400
BLOCK_SIZE = 8
PAIRS = 16
ROUND_S = 1.0
WARMUP_S = 0.5


def measure_critical_sections() -> tuple[int, int]:
    """返回 (commit 最大持锁耗时, compact_publish 最大持锁耗时)。"""
    pool = BlockPool(capacity=CAPACITY, block_size=BLOCK_SIZE)
    manager = BlockManager(pool)
    manager.create_session("s")
    manager.create_session("s-compact")
    writer = Request("w", "s", manager, write=True)
    # 独立压缩会话：预置内容，期间无写者，发布不会与 commit 冲突
    compact_seed = Request("cs", "s-compact", manager, write=True)
    for token in range(64):
        compact_seed.append_token(token + 1)
    compact_seed.commit()
    compact_seed.finish()
    commit_times: list[int] = []
    publish_times: list[int] = []
    stop = threading.Event()

    def contender() -> None:
        while not stop.is_set():
            with manager._lock:
                pass

    threads = [threading.Thread(target=contender, daemon=True)
               for _ in range(6)]
    for thread in threads:
        thread.start()

    try:
        for round_index in range(300):
            for _ in range(BLOCK_SIZE):
                writer.append_token(round_index + 1)
            writer.commit()
            commit_times.append(manager.metrics.max_publish_ns)

            if round_index % 5 == 0:
                source = manager.compact_prepare("s-compact")
                if source is not None:
                    new_ids = tuple(
                        pool.alloc(source.generation).block_id
                        for _ in source.table
                    )
                    published = manager.compact_publish(
                        "s-compact", source, new_ids
                    )
                    publish_times.append(manager.metrics.max_publish_ns)
                    if not published:
                        manager.free_blocks(new_ids)
                        manager.release_compaction_source(source)
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        writer.cancel()
        manager.delete_session("s-compact")
        manager.delete_session("s")
        manager.audit()

    return max(commit_times), max(publish_times or [0])


class SteadyHarness:
    """复用同一池与线程组的稳态工作负载，测量区间内零建拆噪声。"""

    def __init__(self) -> None:
        self.pool = BlockPool(capacity=CAPACITY, block_size=BLOCK_SIZE)
        self.manager = BlockManager(self.pool)
        self.manager.create_session("s-long")
        seed = Request("seed", "s-long", self.manager, write=True)
        for token in range(128):
            seed.append_token((token % 251) + 1)
        seed.commit()
        seed.finish()
        self.pinned_reader = Request(
            "pinned-reader", "s-long", self.manager, write=False
        )
        self.mode = threading.Event()      # True=压缩, False=占位
        self.running = threading.Event()
        self.shutdown = threading.Event()
        self.errors: list[Exception] = []
        self.token_at_start = 0
        self.metrics_at_start: dict = {}
        self.max_tokens = int(CAPACITY * 0.25) * BLOCK_SIZE

        self.threads = [
            threading.Thread(target=self._writer, daemon=True),
            threading.Thread(target=self._reader, daemon=True),
            threading.Thread(target=self._background, daemon=True),
        ]
        for thread in self.threads:
            thread.start()

    def _writer(self) -> None:
        try:
            rotation = 0
            session_id = f"s-write-{rotation}"
            self.manager.create_session(session_id)
            request = Request("steady-writer", session_id,
                              self.manager, write=True)
            count = 0
            while not self.shutdown.is_set():
                self.running.wait()
                if self.shutdown.is_set():
                    break
                count += 1
                request.append_token((count % 251) + 1)
                if count % 32 == 0:
                    request.commit()
                if count >= self.max_tokens:
                    request.finish()
                    self.manager.delete_session(session_id)
                    rotation += 1
                    session_id = f"s-write-{rotation}"
                    self.manager.create_session(session_id)
                    request = Request("steady-writer", session_id,
                                      self.manager, write=True)
                    count = 0
            request.finish()
            self.manager.delete_session(session_id)
        except Exception as exc:  # noqa: BLE001
            self.errors.append(exc)

    def _reader(self) -> None:
        try:
            while not self.shutdown.is_set():
                self.running.wait()
                for position in range(128):
                    self.pinned_reader.read_token(
                        position, (position % 251) + 1
                    )
        except Exception as exc:  # noqa: BLE001
            self.errors.append(exc)

    def _background(self) -> None:
        try:
            compactor = Compactor(
                self.manager, interval_s=0.2,
                copy_block_delay_s=0.00001, free_watermark=1.0,
            )
            compaction_budget = 0
            while not self.shutdown.is_set():
                self.running.wait()
                if self.mode.is_set() and compaction_budget <= 0:
                    compactor.run_once("s-long")
                    compaction_budget = 200  # 每 200 个唤醒周期压缩一次
                compaction_budget -= 1
                # 两种模式保持完全相同的后台唤醒节奏，仅唤醒后动作不同，
                # 从而把对照差异隔离为“是否做压缩”本身
                time.sleep(0.00001)
        except Exception as exc:  # noqa: BLE001
            self.errors.append(exc)

    def measure(self, with_compaction: bool, duration_s: float):
        if self.errors:
            raise self.errors[0]
        self.mode.set() if with_compaction else self.mode.clear()
        start_tokens = self.manager.metrics.tokens_appended
        start = time.perf_counter_ns()
        self.running.set()
        time.sleep(duration_s)
        self.running.clear()
        elapsed_ns = time.perf_counter_ns() - start
        produced = self.manager.metrics.tokens_appended - start_tokens
        tps = produced / (elapsed_ns / 1e9)
        return tps, self.manager.metrics

    def close(self) -> None:
        self.shutdown.set()
        self.running.set()
        for thread in self.threads:
            thread.join(timeout=3)
        if self.errors:
            raise self.errors[0]
        self.pinned_reader.finish()
        self.manager.delete_session("s-long")
        self.manager.audit()
        assert self.manager.metrics.max_used_blocks <= CAPACITY


def main() -> int:
    print("== 临界区微基准（6 线程锁竞争，300 次提交） ==")
    commit_hold, publish_hold = measure_critical_sections()
    print(f"  commit 锁获取最大耗时:  {commit_hold / 1e3:.1f} us")
    print(f"  compact 发布持锁最大:   {publish_hold / 1e3:.1f} us")

    print(f"\n== 稳态吞吐（A/B 交错 {PAIRS} 对，每段 {ROUND_S}s） ==")
    print("  预热中...")
    harness = SteadyHarness()
    harness.measure(False, WARMUP_S)
    harness.measure(True, WARMUP_S)
    base_rates: list[float] = []
    comp_rates: list[float] = []
    last_metrics = None
    for pair_index in range(PAIRS):
        base_tps, _ = harness.measure(False, ROUND_S)
        comp_tps, comp_metrics = harness.measure(True, ROUND_S)
        base_rates.append(base_tps)
        comp_rates.append(comp_tps)
        last_metrics = comp_metrics
        pair_delta = (base_tps - comp_tps) / base_tps * 100
        print(f"  对 {pair_index:2d}: 基线 {base_tps:,.0f}  "
              f"压缩 {comp_tps:,.0f} tokens/s  差值 {pair_delta:+.2f}%")

    base_median = statistics.median(base_rates)
    comp_median = statistics.median(comp_rates)
    regression = (base_median - comp_median) / base_median
    paired_deltas = sorted(
        (b - c) / b for b, c in zip(base_rates, comp_rates)
    )
    trim = max(3, PAIRS // 5)
    trimmed = paired_deltas[trim: PAIRS - trim]
    paired_regression = statistics.fmean(trimmed)

    print("\n== 汇总 ==")
    print(f"  基线中位吞吐: {base_median:,.0f} tokens/s")
    print(f"  压缩中位吞吐: {comp_median:,.0f} tokens/s")
    print(f"  吞吐下降(总量中位数): {regression * 100:.2f}%")
    print(f"  吞吐下降(配对截尾均值): {paired_regression * 100:.2f}% "
          f"(限制 10%)")
    print(f"  压缩运行 {last_metrics.compaction_runs} 次，"
          f"搬运 {last_metrics.blocks_copied} block，"
          f"中止 {last_metrics.compaction_aborted} 次")
    print(f"  峰值 block: {last_metrics.max_used_blocks}/{CAPACITY}")
    print(f"  发布临界区最大耗时(微基准): {publish_hold / 1e6:.3f}ms "
          f"(限制 50ms)")

    checks = [
        (publish_hold <= PAUSE_LIMIT_NS, "发布停顿 <= 50ms"),
        (commit_hold <= PAUSE_LIMIT_NS, "提交停顿 <= 50ms"),
        (paired_regression <= THROUGHPUT_REGRESSION_LIMIT,
         "吞吐下降(配对截尾均值) <= 10%"),
        (last_metrics.max_used_blocks <= CAPACITY, "内存受固定预算限制"),
        (not last_metrics.violations,
         "零失效读 / 零错误快照 / 零重复回收"),
        (last_metrics.compaction_runs > 0, "压缩确实被触发"),
    ]
    ok = True
    print()
    for passed, label in checks:
        print(f"  [{'通过' if passed else '失败'}] {label}")
        ok = ok and passed
    if last_metrics.violations:
        print("  违例:", last_metrics.violations)
    harness.close()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
