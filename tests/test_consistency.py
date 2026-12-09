"""功能一致性测试：快照原子性、旧 generation 保护、压缩中止与审计。"""

import time
import unittest

from kvcompaction import (
    ALIVE,
    Compactor,
    OutOfBlocksError,
    Request,
)

from support import make_stack, seed_session, verify_session_content


class SnapshotTests(unittest.TestCase):
    def test_commit_publishes_ordered_immutable_snapshot(self):
        pool, _, manager = make_stack(capacity=64, block_size=4)
        manager.create_session("s")
        tokens = seed_session(manager, "s", token_count=18, block_size=4)
        snapshot = manager.current_snapshot("s")
        self.assertEqual(len(snapshot.table), 5)
        with self.assertRaises(TypeError):
            snapshot.table[0] = 999  # type: ignore[index]
        verify_session_content(manager, pool, "s", tokens)
        manager.audit()

    def test_reader_pins_old_generation_across_compaction(self):
        pool, _, manager = make_stack(capacity=64, block_size=4)
        manager.create_session("s")
        tokens = seed_session(manager, "s", token_count=24, block_size=4)

        reader = Request("reader", "s", manager, write=False)
        pinned_gen = reader.snapshot.generation

        compactor = Compactor(manager, interval_s=0.01,
                              copy_block_delay_s=0.001, free_watermark=1.0)
        compactor.start()
        deadline = time.time() + 0.3
        while time.time() < deadline:
            if manager.current_generation("s") > pinned_gen:
                break
            time.sleep(0.01)
        compactor.stop()

        self.assertGreater(manager.current_generation("s"), pinned_gen)
        for position, token in enumerate(tokens):
            reader.read_token(position, token)
        self.assertEqual(reader.snapshot.generation, pinned_gen)
        reader.finish()
        manager.audit()

    def test_compaction_aborts_when_generation_advances(self):
        pool, _, manager = make_stack(capacity=64, block_size=4)
        manager.create_session("s")
        seed_session(manager, "s", token_count=16, block_size=4)
        compactor = Compactor(manager, interval_s=1.0,
                              copy_block_delay_s=0.05, free_watermark=1.0)

        source = manager.compact_prepare("s")
        self.assertIsNotNone(source)

        # 压缩拷贝期间另一个写请求提交，generation 前进
        writer = Request("w", "s", manager, write=True)
        for token in range(8):
            writer.append_token(token + 7)
        writer.commit()
        writer.finish()

        new_ids = tuple(pool.alloc(99).block_id for _ in source.table)
        published = manager.compact_publish("s", source, new_ids)
        self.assertFalse(published)
        manager.free_blocks(new_ids)
        manager.release_compaction_source(source)
        manager.audit()

    def test_repeated_compaction_chain_keeps_content(self):
        pool, _, manager = make_stack(capacity=128, block_size=4)
        manager.create_session("s")
        tokens = seed_session(manager, "s", token_count=32, block_size=4)
        compactor = Compactor(manager, interval_s=0.005,
                              copy_block_delay_s=0.0005, free_watermark=1.0)
        compactor.start()
        time.sleep(0.4)
        compactor.stop()
        self.assertGreater(compactor.stats.published, 5)
        self.assertEqual(compactor.stats.aborted, 0)
        verify_session_content(manager, pool, "s", tokens)
        manager.audit()


class BudgetTests(unittest.TestCase):
    def test_allocation_never_exceeds_fixed_budget(self):
        capacity = 12
        pool, _, manager = make_stack(capacity=capacity, block_size=4)
        manager.create_session("s")
        request = Request("w", "s", manager, write=True, alloc_timeout_s=0.05)
        with self.assertRaises(OutOfBlocksError):
            for token in range(capacity * 4 + 4):
                request.append_token(token + 1)
        self.assertLessEqual(pool.used_count(), capacity)
        # 取消后全部预算归还
        request.cancel()
        manager.audit()
        self.assertEqual(pool.free_count(), capacity)

    def test_compaction_peak_stays_within_budget(self):
        capacity = 80
        pool, metrics, manager = make_stack(capacity=capacity, block_size=4)
        manager.create_session("s")
        seed_session(manager, "s", token_count=64, block_size=4)
        compactor = Compactor(manager, interval_s=0.005,
                              copy_block_delay_s=0.001, free_watermark=1.0)
        compactor.start()
        time.sleep(0.3)
        compactor.stop()
        self.assertLessEqual(metrics.max_used_blocks, capacity)
        self.assertGreater(compactor.stats.published, 0)
        manager.audit()


class RefcountTests(unittest.TestCase):
    def test_double_release_is_hard_error(self):
        pool, _, manager = make_stack(capacity=32, block_size=4)
        manager.create_session("s")
        request = Request("w", "s", manager, write=True)
        for token in range(6):
            request.append_token(token + 1)
        request.cancel()
        self.assertFalse(request.cancel())
        with self.assertRaises(AssertionError):
            pool.dec_ref(0)
        manager.audit()

    def test_pinned_snapshot_blocks_are_not_recycled(self):
        pool, _, manager = make_stack(capacity=32, block_size=4)
        manager.create_session("s")
        seed_session(manager, "s", token_count=16, block_size=4)
        reader = Request("reader", "s", manager, write=False)
        pinned_ids = list(reader.snapshot.table)
        compactor = Compactor(manager, interval_s=0.005,
                              copy_block_delay_s=0.0005, free_watermark=1.0)
        compactor.start()
        time.sleep(0.2)
        compactor.stop()
        for block_id in pinned_ids:
            self.assertEqual(pool.get(block_id).state, ALIVE)
        reader.finish()
        manager.audit()


if __name__ == "__main__":
    unittest.main(verbosity=2)
