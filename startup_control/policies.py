"""名额策略：决定一份服务声明要占哪些池子、每个池子当前容量是多少。

两个对照实现：
  FixedConcurrencyPolicy —— 固定并发：一个全局池，所有启动共用一个数字。
    它不看依赖端报告，所以容量估错时要么压垮依赖端、要么浪费节点余量。
  PerDependencyPolicy —— 按依赖分别发放：每个依赖端一个池，
    容量来自依赖端报告；报告停滞（stall）即不再新发该端的名额，
    但已发放的租约不受影响（在途实例照常收尾）。
"""
from __future__ import annotations

from abc import ABC, abstractmethod

from .model import DependencyReport, ServiceDeclaration


class QuotaPolicy(ABC):
    @abstractmethod
    def permits_for(self, decl: ServiceDeclaration) -> dict[str, int]:
        """准入时整段预留的名额：池子 -> 数量。"""

    @abstractmethod
    def release_for_stage(self, decl: ServiceDeclaration, stage_index: int) -> dict[str, int]:
        """跨过第 stage_index 段后应释放的部分名额。"""

    @abstractmethod
    def capacity_of(self, pool: str, now: float) -> int:
        """该池当前可用于新发放的容量。"""

    @abstractmethod
    def on_report(self, report: DependencyReport, now: float) -> None: ...

    @abstractmethod
    def stalled_pools(self, now: float) -> frozenset[str]:
        """当前处于停顿状态的池（曾报告过、但报告已失效或不健康）。"""


class FixedConcurrencyPolicy(QuotaPolicy):
    """固定并发：只看一个全局数字（典型来源是节点余量），不看依赖端。"""

    POOL = "global"

    def __init__(self, limit: int):
        if limit < 1:
            raise ValueError("limit 必须 >= 1")
        self.limit = limit

    def permits_for(self, decl: ServiceDeclaration) -> dict[str, int]:
        return {self.POOL: 1}

    def release_for_stage(self, decl: ServiceDeclaration, stage_index: int) -> dict[str, int]:
        return {}  # 全局池没有"部分"可放，整租约结束才释放

    def capacity_of(self, pool: str, now: float) -> int:
        return self.limit if pool == self.POOL else 0

    def on_report(self, report: DependencyReport, now: float) -> None:
        pass  # 定义上的弱点：依赖端说什么它都听不见

    def stalled_pools(self, now: float) -> frozenset[str]:
        return frozenset()


class PerDependencyPolicy(QuotaPolicy):
    """按依赖分别发放：容量 = min(静态上限, 依赖端报告的余量)，报告停滞则归零（仅对新发放）。"""

    def __init__(self, report_ttl: float = 15.0, static_caps: dict[str, int] | None = None):
        if report_ttl <= 0:
            raise ValueError("report_ttl 必须 > 0")
        self.report_ttl = report_ttl
        self.static_caps = dict(static_caps or {})
        # dependency -> (max_inflight, healthy, 最后报告时刻)
        self._reports: dict[str, tuple[int, bool, float]] = {}

    def permits_for(self, decl: ServiceDeclaration) -> dict[str, int]:
        out: dict[str, int] = {}
        for stage in decl.stages:
            out[stage.dependency] = out.get(stage.dependency, 0) + stage.weight
        return out

    def release_for_stage(self, decl: ServiceDeclaration, stage_index: int) -> dict[str, int]:
        stage = decl.stages[stage_index]
        return {stage.dependency: stage.weight}

    def capacity_of(self, pool: str, now: float) -> int:
        rep = self._reports.get(pool)
        if rep is None:
            return 0  # 从未报告过的依赖端：不放行（fail-safe）
        max_inflight, healthy, at = rep
        if not healthy or now - at > self.report_ttl:
            return 0
        cap = max(0, max_inflight)
        if pool in self.static_caps:
            cap = min(cap, self.static_caps[pool])
        return cap

    def on_report(self, report: DependencyReport, now: float) -> None:
        self._reports[report.dependency] = (report.max_inflight, report.healthy, now)

    def stalled_pools(self, now: float) -> frozenset[str]:
        return frozenset(
            dep
            for dep, (_, healthy, at) in self._reports.items()
            if not healthy or now - at > self.report_ttl
        )
