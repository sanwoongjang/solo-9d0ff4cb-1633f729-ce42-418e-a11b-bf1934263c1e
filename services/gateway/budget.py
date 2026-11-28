"""全局共享的重试名额（token budget）。

规则（需求口径）：
- 所有查询共用同一份名额；
- 初始名额为 0；
- 每累计 4 次「首发」返回 200，补 1 个名额；
- 名额最多存 2 个，存满后补发机会挂起，等有空位再入账；
- 只有发起重试时才扣除名额；扣完后即便重试超时，也算已用；
- 首发请求永远不检查/不占用名额，因此重试在途不会阻塞任何首发。

轮次（generation）：
- 名额按「轮次」记账。查询在网关**受理时**领取当时的轮次号，之后无论
  在队列里等多久、转发多久，都只属于那一轮；
- 清零会原子地开启新轮次（generation + 1）并清空计数，不等待任何在途查询；
- 旧轮次的查询不会把首发 200 计入新一轮，也不会消耗新一轮的名额；
  其已经发出的重试照常结束，结果照常返回、照常可查。

本模块只做线程安全的计数，不涉及 HTTP，方便单测。
"""

from __future__ import annotations

import threading


class RetryBudget:
    REFILL_EVERY = 4  # 每 4 次首发 200
    MAX_TOKENS = 2     # 最多存 2 个

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._generation = 0
        self._zero_counters()

    def _zero_counters(self) -> None:
        # 累计首发 200 次数
        self._first_200_total = 0
        # 累计已发放名额 / 累计已消耗名额；当前名额 = 发放 - 消耗
        self._refilled_total = 0
        self._consumed_total = 0

    def reset(self) -> None:
        """清零名额并开启新轮次；不等待在途查询，立即生效。"""
        with self._lock:
            self._generation += 1
            self._zero_counters()

    def current_generation(self) -> int:
        """返回当前轮次号；查询应在受理时读取并一直携带。"""
        with self._lock:
            return self._generation

    def is_current(self, generation: int) -> bool:
        with self._lock:
            return generation == self._generation

    def record_first_200(self, generation: int | None = None) -> bool:
        """首发收到 200 时调用，按累计计数补发名额（上限 MAX_TOKENS）。

        generation 为查询受理时领取的轮次；传入旧轮次时直接忽略，
        返回 False，表示这次成功不计入当前轮次。
        """
        with self._lock:
            if generation is not None and generation != self._generation:
                return False
            self._first_200_total += 1
            earned = self._first_200_total // self.REFILL_EVERY
            # 存满时 refilled 暂时落后于 earned，进度保留；
            # 一旦名额被消耗出空位，后续再有首发 200 即会补入账。
            while (
                self._refilled_total < earned
                and (self._refilled_total - self._consumed_total) < self.MAX_TOKENS
            ):
                self._refilled_total += 1
            return True

    def try_consume(self, generation: int | None = None) -> bool:
        """发起重试前调用：有名额则原子扣 1 个并返回 True，否则 False。

        旧轮次（清零前受理）的查询一律拿不到名额，返回 False。
        """
        return self.consume(generation) == "ok"

    def consume(self, generation: int | None = None) -> str:
        """发起重试前调用，返回 "ok" / "empty" / "stale"。

        "stale" 表示查询属于清零前的旧轮次：不扣名额、也不允许重试。
        """
        with self._lock:
            if generation is not None and generation != self._generation:
                return "stale"
            if self._refilled_total - self._consumed_total > 0:
                self._consumed_total += 1
                return "ok"
            return "empty"

    def state(self) -> dict:
        with self._lock:
            tokens = self._refilled_total - self._consumed_total
            return {
                "generation": self._generation,
                "tokens": tokens,
                "max_tokens": self.MAX_TOKENS,
                "refill_every": self.REFILL_EVERY,
                "first_200_total": self._first_200_total,
                "refilled_total": self._refilled_total,
                "consumed_total": self._consumed_total,
                # 距离下一个补发名额还缺几次首发 200
                "progress": self._first_200_total % self.REFILL_EVERY,
            }
