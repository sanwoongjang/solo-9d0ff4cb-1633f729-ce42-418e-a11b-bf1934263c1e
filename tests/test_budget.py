"""RetryBudget 单元测试（纯标准库）：python3 tests/test_budget.py"""
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "services", "gateway"))
from budget import RetryBudget  # noqa: E402


class TestRetryBudget(unittest.TestCase):
    def test_initial_zero(self):
        b = RetryBudget()
        self.assertEqual(b.state()["tokens"], 0)

    def test_refill_every_four_first_200(self):
        b = RetryBudget()
        for _ in range(3):
            b.record_first_200()
        self.assertEqual(b.state()["tokens"], 0)
        b.record_first_200()  # 第 4 次
        self.assertEqual(b.state()["tokens"], 1)
        for _ in range(4):
            b.record_first_200()  # 第 8 次
        self.assertEqual(b.state()["tokens"], 2)

    def test_cap_two_with_banked_progress(self):
        b = RetryBudget()
        for _ in range(12):  # 本应发 3 个，但上限 2
            b.record_first_200()
        s = b.state()
        self.assertEqual(s["tokens"], 2)
        self.assertEqual(s["refilled_total"], 2)
        # 消耗一个后，挂起的补发应在下次首发 200 时入账，进度不丢
        self.assertTrue(b.try_consume())
        self.assertEqual(b.state()["tokens"], 1)
        b.record_first_200()
        self.assertEqual(b.state()["tokens"], 2)

    def test_consume_deducts_and_empty_returns_false(self):
        b = RetryBudget()
        self.assertFalse(b.try_consume())  # 初始 0，拿不到
        for _ in range(4):
            b.record_first_200()
        self.assertTrue(b.try_consume())
        self.assertEqual(b.state()["tokens"], 0)
        self.assertFalse(b.try_consume())  # 扣掉后超时也算已用、不退回

    def test_concurrent_consume_only_one_wins(self):
        b = RetryBudget()
        for _ in range(4):
            b.record_first_200()
        wins = []
        lock = threading.Lock()

        def worker():
            ok = b.try_consume()
            with lock:
                wins.append(ok)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(wins), 1)  # 只有一个线程抢到最后名额
        self.assertEqual(b.state()["tokens"], 0)

    def test_reset(self):
        b = RetryBudget()
        for _ in range(4):
            b.record_first_200()
        b.reset()
        self.assertEqual(b.state()["tokens"], 0)
        self.assertEqual(b.state()["first_200_total"], 0)

    # —— 轮次（清零）语义 ——
    def test_reset_bumps_generation(self):
        b = RetryBudget()
        g0 = b.current_generation()
        b.reset()
        self.assertEqual(b.current_generation(), g0 + 1)
        self.assertEqual(b.state()["generation"], g0 + 1)

    def test_late_first_200_from_old_generation_not_counted(self):
        b = RetryBudget()
        old = b.current_generation()
        b.reset()
        # 清零前受理、清零后才返回的 4 次首发 200 不计入新轮次
        for _ in range(4):
            self.assertFalse(b.record_first_200(old))
        s = b.state()
        self.assertEqual(s["first_200_total"], 0)
        self.assertEqual(s["tokens"], 0)
        # 新轮次的查询照常累计
        new = b.current_generation()
        for _ in range(4):
            self.assertTrue(b.record_first_200(new))
        self.assertEqual(b.state()["tokens"], 1)

    def test_old_generation_cannot_consume_new_token(self):
        b = RetryBudget()
        old = b.current_generation()
        b.reset()
        for _ in range(4):
            b.record_first_200(b.current_generation())
        self.assertEqual(b.state()["tokens"], 1)
        # 旧轮次查询在清零后回来的 503：拿不到名额、也不消耗新名额
        self.assertFalse(b.try_consume(old))
        self.assertEqual(b.consume(old), "stale")
        self.assertEqual(b.state()["tokens"], 1)
        self.assertEqual(b.state()["consumed_total"], 0)
        # 新轮次查询仍可正常扣减
        self.assertEqual(b.consume(b.current_generation()), "ok")
        self.assertEqual(b.state()["tokens"], 0)

    def test_reset_does_not_wait_for_inflight(self):
        # 清零只是换轮次，在途查询的后续调用不会被阻塞
        b = RetryBudget()
        old = b.current_generation()
        done = []

        def late():
            b.record_first_200(old)
            done.append(True)

        import time
        t = threading.Thread(target=late)
        t.start()
        b.reset()
        t.join(timeout=1)
        self.assertTrue(done)
        self.assertEqual(b.state()["first_200_total"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
