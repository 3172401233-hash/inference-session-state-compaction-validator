"""持续推理 + 突发取消 + 高频压缩的 soak 验证（验收场景）。"""

import threading
import time
import unittest

from kvcompaction import Compactor, Request

from support import (
    BurstCanceller,
    Reader,
    Writer,
    assert_no_worker_errors,
    make_stack,
    seed_session,
    verify_session_content,
)


class SoakTests(unittest.TestCase):
    def test_tight_budget_pressure_never_deadlocks_or_overruns(self):
        capacity = 48
        pool, metrics, manager = make_stack(capacity=capacity, block_size=8)
        manager.create_session("s-long")
        seed_tokens = seed_session(
            manager, "s-long", token_count=32, block_size=8
        )
        stop = threading.Event()
        errors: list[Exception] = []

        compactor = Compactor(manager, interval_s=0.002,
                              copy_block_delay_s=0.0002,
                              free_watermark=1.0)
        compactor.start()

        def pressured_writer(index: int) -> None:
            try:
                rotation = 0
                while not stop.is_set():
                    session_id = f"s-p-{index}-{rotation}"
                    manager.create_session(session_id)
                    request = Request(f"pw-{index}-{rotation}", session_id,
                                      manager, write=True,
                                      alloc_timeout_s=1.0)
                    for token in range((rotation % 12) + 1):
                        request.append_token(token + 1)
                    if rotation % 3 == 0:
                        request.cancel()
                    else:
                        request.commit()
                        request.finish()
                    manager.delete_session(session_id)
                    rotation += 1
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        def long_reader() -> None:
            try:
                reader = Request("p-reader", "s-long", manager, write=False)
                while not stop.is_set():
                    for position, token in enumerate(seed_tokens):
                        reader.read_token(position, token)
                reader.finish()
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [
            threading.Thread(target=pressured_writer, args=(i,), daemon=True)
            for i in range(4)
        ] + [threading.Thread(target=long_reader, daemon=True)]
        for thread in threads:
            thread.start()
        time.sleep(2.0)
        stop.set()
        for thread in threads:
            thread.join(timeout=10)
        compactor.stop()

        assert_no_worker_errors(errors)
        self.assertFalse(any(t.is_alive() for t in threads))
        manager.audit()
        self.assertLessEqual(metrics.snapshot()["max_used_blocks"], capacity)
        self.assertEqual(metrics.violations, [])
        self.assertEqual(len(manager._active_requests), 0)

    def test_sustained_inference_with_burst_cancellation(self):
        capacity = 200
        pool, metrics, manager = make_stack(capacity=capacity, block_size=8)
        manager.create_session("s-write")
        manager.create_session("s-burst")
        manager.create_session("s-long")

        # 两个会话各预置已知内容，供读线程持续校验
        write_tokens = seed_session(
            manager, "s-write", token_count=64, block_size=8
        )
        seed_tokens = seed_session(
            manager, "s-burst", token_count=48, block_size=8
        )
        long_tokens = seed_session(
            manager, "s-long", token_count=64, block_size=8
        )

        stop = threading.Event()
        errors: list[Exception] = []

        writers = [
            Writer(f"writer-{i}", "s-write", manager, stop,
                   commit_every=24, token_delay_s=0.00005,
                   error_box=errors)
            for i in range(3)
        ]
        readers = [
            Reader(f"reader-seed-{i}", "s-write", manager, stop,
                   verify_length=len(write_tokens), error_box=errors)
            for i in range(2)
        ] + [
            Reader("reader-burst", "s-burst", manager, stop,
                   verify_length=len(seed_tokens), error_box=errors)
        ] + [
            Reader("reader-long", "s-long", manager, stop,
                   verify_length=len(long_tokens), error_box=errors)
        ]
        canceller = BurstCanceller(manager, stop, errors, burst_size=30)
        compactor = Compactor(manager, interval_s=0.002,
                              copy_block_delay_s=0.0001, free_watermark=1.0)

        compactor.start()
        for thread in readers + writers + [canceller]:
            thread.start()
        time.sleep(3.0)
        stop.set()
        for thread in writers + readers + [canceller]:
            thread.join(timeout=10)
        compactor.stop()

        assert_no_worker_errors(errors)
        for thread in writers + readers:
            self.assertFalse(thread.is_alive())

        manager.audit()
        snapshot = metrics.snapshot()

        # 固定预算从未被突破
        self.assertLessEqual(snapshot["max_used_blocks"], capacity)
        # 长会话保证压缩在持续发生（短会话跳过属于预期）
        self.assertGreater(snapshot["compaction_runs"], 5)
        self.assertGreater(snapshot["blocks_copied"], 0)
        # 取消与重复取消都被安全处理
        self.assertGreater(snapshot["requests_cancelled"], 100)
        self.assertGreater(snapshot["double_release_attempts"], 100)
        # 没有任何一致性违例
        self.assertEqual(metrics.violations, [])
        # 活动请求与压缩中转全部清理干净
        self.assertEqual(len(manager._active_requests), 0)
        self.assertEqual(manager._inflight_compaction, set())

        # 压缩后预置会话内容仍完整可读（轮转会话已在写线程内删除）
        verify_session_content(manager, pool, "s-burst", seed_tokens)

    def test_long_lived_readers_survive_many_generations(self):
        pool, metrics, manager = make_stack(capacity=160, block_size=8)
        manager.create_session("s")
        tokens = seed_session(manager, "s", token_count=64, block_size=8)
        stop = threading.Event()
        errors: list[Exception] = []

        long_reader = Reader("long-reader", "s", manager, stop,
                             verify_length=len(tokens), error_box=errors)
        long_reader.start()
        compactor = Compactor(manager, interval_s=0.003,
                              copy_block_delay_s=0.0001, free_watermark=1.0)
        compactor.start()

        # 同步写线程不断推进 generation
        writer = Writer("writer", "s", manager, stop, commit_every=16,
                        token_delay_s=0.0002, error_box=errors)
        writer.start()
        time.sleep(2.0)
        stop.set()
        writer.join(timeout=10)
        long_reader.join(timeout=10)
        compactor.stop()

        assert_no_worker_errors(errors)
        self.assertGreater(metrics.snapshot()["tokens_committed"], 200)
        self.assertGreater(compactor.stats.published, 5)
        manager.audit()
        self.assertEqual(metrics.violations, [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
