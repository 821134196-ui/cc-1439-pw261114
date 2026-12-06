"""虚拟时钟：场景可重跑的前提是所有时间都来自注入的时钟，而不是 wall-clock。"""
from __future__ import annotations


class ManualClock:
    def __init__(self, start: float = 0.0):
        self.now = start

    def advance_to(self, t: float) -> None:
        if t < self.now:
            raise ValueError(f"时钟不能回拨: {self.now} -> {t}")
        self.now = t

    def advance(self, dt: float = 1.0) -> None:
        self.advance_to(self.now + dt)
