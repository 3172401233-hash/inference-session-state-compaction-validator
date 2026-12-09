"""取消语义测试：恰好一次释放、并发取消、取消后引用无泄漏。"""

import threading
import time
import unittest

from kvcompaction import Compactor, Request

from support import (
    assert_no_worker_errors,
    make_stack,
    seed_session,
)


class CancellationTests(unittest.TestCase):
    def test_cancel_releases_every_reference_once(self):
        pool, metrics, manager = make_stack(capacity=64, block_size=4)
        manager.create_session("s")
        seed_session(manager, "s", token_count=16, block_size=4)
        used_before = pool.used_count()

        request = Request("w", "s", manager, write=True)
        for token in range(10):
            request.append_token(token + 1)
        with_tail = pool.used_count()
        self.assertGreater(with_tail, used_before)

        self.assertTrue(request.cancel())
        # 重复取消不再执行任何释放
        self.assertFalse(request.cancel())
        self.assertFalse(request.finish())
        self.assertEqual(pool.used_count(), used_before)
        self.assertEqual(metrics.snapshot()["double_release_attempts"], 2)
        manager.audit()

    def test_concurrent_cancel_is_safe(self):
        pool, _, manager = make_stack(capacity=128, block_size=4)
        manager.create_session("s")
        errors: list[Exception] = []

        def workload(index: int) -> None:
            try:
                for round_index in range(50):
                    session_id = f"s-c-{index}-{round_index}"
                    manager.create_session(session_id)
                    request = Request(f"c-{index}-{round_index}", session_id,
                                      manager, write=True)
                    for token in range((round_index % 10) + 1):
                        request.append_token(token + 1)
                    barrier = threading.Barrier(2)

                    def cancel_twice() -> None:
                        try:
                            barrier.wait()
                            request.cancel()
                            request.cancel()
                        except Exception as exc:  # noqa: BLE001
                            errors.append(exc)

                    canceller = threading.Thread(target=cancel_twice, daemon=True)
                    canceller.start()
                    barrier.wait()
                    request.cancel()
                    canceller.join()
                    manager.delete_session(session_id)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [
            threading.Thread(target=workload, args=(i,), daemon=True)
            for i in range(4)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert_no_worker_errors(errors)
        manager.audit()

    def test_cancel_under_active_compaction_leaves_no_leak(self):
        pool, metrics, manager = make_stack(capacity=96, block_size=4)
        manager.create_session("s")
        seed_session(manager, "s", token_count=40, block_size=4)
        compactor = Compactor(manager, interval_s=0.004,
                              copy_block_delay_s=0.002, free_watermark=1.0)
        compactor.start()

        stop = threading.Event()
        errors: list[Exception] = []

        def churn(index: int) -> None:
            try:
                round_index = 0
                while not stop.is_set():
                    round_index += 1
                    session_id = f"s-churn-{index}-{round_index}"
                    manager.create_session(session_id)
                    request = Request(f"churn-{index}-{round_index}",
                                      session_id, manager, write=True)
                    for token in range((round_index % 8) + 1):
                        request.append_token(token + 1)
                        time.sleep(0.0002)
                    if round_index % 2 == 0:
                        request.cancel()
                    else:
                        request.commit()
                        request.finish()
                    manager.delete_session(session_id)
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        workers = [threading.Thread(target=churn, args=(i,), daemon=True)
                   for i in range(4)]
        for worker in workers:
            worker.start()
        time.sleep(1.0)
        stop.set()
        for worker in workers:
            worker.join()
        compactor.stop()

        assert_no_worker_errors(errors)
        manager.audit()
        # 所有活动请求结束后，除当前快照外不应有遗留临时引用
        self.assertEqual(len(manager._active_requests), 0)
        self.assertEqual(manager._inflight_compaction, set())

    def test_cancel_then_reuse_budget(self):
        pool, _, manager = make_stack(capacity=16, block_size=4)
        manager.create_session("s0")
        for round_index in range(20):
            session_id = f"s-reuse-{round_index}"
            manager.create_session(session_id)
            request = Request(f"r-{round_index}", session_id,
                              manager, write=True, alloc_timeout_s=0.2)
            for token in range(12):
                request.append_token(token + round_index + 1)
            request.cancel()
            manager.delete_session(session_id)
            self.assertLessEqual(pool.used_count(), pool.capacity)
        # 单独验证提交路径的预算复用
        manager.create_session("s-commit")
        request = Request("r-commit", "s-commit", manager, write=True)
        for token in range(12):
            request.append_token(token + 1)
        request.commit()
        request.finish()
        manager.delete_session("s-commit")
        self.assertEqual(pool.free_count(), pool.capacity)
        manager.audit()


if __name__ == "__main__":
    unittest.main(verbosity=2)
