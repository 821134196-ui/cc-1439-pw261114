"""确定性场景引擎：虚拟时钟 + 脚本化动作，场景可以随时原样重跑。

- Simulator：按整数 tick 推进时钟，每个 tick 先执行到点动作，再让控制器
  tick()（回收过期租约、刷新停顿状态、排水），最后跑钩子。
- attach_driver：扮演"虚拟工作负载"——监听 granted 事件，按实例脚本
  在将来的时刻回报 advance()；实例卡住（耗时 None）就什么都不排，
  等控制器过期回收。
- analyze：从事件日志重建各依赖端*实际承受*的并发，用来判定
  "这个策略有没有让依赖端过载"——它对任何策略都适用，包括不看报告的固定并发。
"""
from __future__ import annotations

import heapq
import itertools
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable

from .clock import ManualClock
from .controller import AdmissionController
from .model import Event, ServiceDeclaration


class Simulator:
    def __init__(self, controller: AdmissionController, clock: ManualClock):
        self.controller = controller
        self.clock = clock
        self._actions: list[tuple[float, int, Callable[[], None]]] = []
        self._counter = itertools.count()
        self.hooks: list[Callable[[], None]] = []

    def at(self, t: float, fn: Callable[[], None]) -> None:
        heapq.heappush(self._actions, (t, next(self._counter), fn))

    def run(self, until: float) -> None:
        self._step()  # t=0 的动作
        while self.clock.now < until:
            self.clock.advance(1)
            self._step()

    def _step(self) -> None:
        now = self.clock.now
        while self._actions and self._actions[0][0] <= now:
            _, _, fn = heapq.heappop(self._actions)
            fn()
        self.controller.tick()
        for hook in self.hooks:
            hook()


@dataclass(frozen=True)
class InstanceScript:
    """一个实例的行为脚本。

    attempts[k] 是第 k 次尝试（第 k 份租约）各段的耗时；None 表示卡在该段。
    最后一次尝试之后的尝试复用 attempts[-1]。retry_at 里排额外的 start() 调用。
    """
    instance: str
    service: str
    start_at: float
    attempts: tuple[tuple[float | None, ...], ...]
    retry_at: tuple[float, ...] = ()


def attach_driver(sim: Simulator, scripts: list[InstanceScript]) -> None:
    """把实例脚本接到模拟器上：被放行后按脚本推进各段，重试也按脚本再来。"""
    controller = sim.controller
    by_instance = {s.instance: s for s in scripts}
    grant_count: dict[str, int] = defaultdict(int)
    cursor = 0

    def hook() -> None:
        nonlocal cursor
        events = controller.events
        while cursor < len(events):
            ev = events[cursor]
            cursor += 1
            if ev.kind != "granted":
                continue
            script = by_instance[ev.instance]
            attempt = grant_count[ev.instance]
            grant_count[ev.instance] += 1
            durations = script.attempts[min(attempt, len(script.attempts) - 1)]
            lease_id = ev.detail["lease_id"]
            t = ev.at
            for d in durations:
                if d is None:
                    break  # 卡在这一段：不再排任何动作，等租约过期
                t += d
                sim.at(t, lambda inst=ev.instance, lid=lease_id:
                       controller.advance(inst, lease_id=lid))

    sim.hooks.append(hook)
    for s in scripts:
        sim.at(s.start_at, lambda s=s: controller.start(s.instance, s.service))
        for t in s.retry_at:
            sim.at(t, lambda s=s: controller.start(s.instance, s.service))


@dataclass(frozen=True)
class Analysis:
    peak: dict[str, int]          # 各依赖端实际承受的并发峰值
    excess: dict[str, int]        # 峰值超出真实容量的部分（>0 即过载）
    grant_order: list[str]        # 启动顺序（granted 事件的顺序）
    makespan: float               # 最后一个 completed 的时刻
    completed: int


def analyze(events: list[Event],
            decls: list[ServiceDeclaration],
            true_caps: dict[str, int]) -> Analysis:
    """从事件日志重建依赖端实际负载。真实容量由场景旁路给出——
    固定并发策略自己不知道依赖端容量，但过载是客观事实。"""
    dep_of_stage = {
        d.service: {s.name: s.dependency for s in d.stages} for d in decls
    }
    lease_dep: dict[str, str] = {}
    lease_svc: dict[str, str] = {}
    active: dict[str, int] = defaultdict(int)
    peak: dict[str, int] = defaultdict(int)
    grant_order: list[str] = []
    completed = 0
    makespan = 0.0

    for ev in events:
        d = ev.detail
        if ev.kind == "granted":
            svc = d["service"]
            lease_svc[d["lease_id"]] = svc
            dep = dep_of_stage[svc][d["stage"]]
            lease_dep[d["lease_id"]] = dep
            active[dep] += 1
            peak[dep] = max(peak[dep], active[dep])
            grant_order.append(ev.instance)
        elif ev.kind == "advanced":
            lid = d["lease_id"]
            old = lease_dep[lid]
            active[old] -= 1
            new = dep_of_stage[lease_svc[lid]][d["next_stage"]]
            lease_dep[lid] = new
            active[new] += 1
            peak[new] = max(peak[new], active[new])
        elif ev.kind in ("completed", "failed", "expired"):
            dep = lease_dep.pop(d["lease_id"], None)
            if dep is not None:
                active[dep] -= 1
            if ev.kind == "completed":
                completed += 1
                makespan = max(makespan, ev.at)

    excess = {p: max(0, peak.get(p, 0) - cap) for p, cap in true_caps.items()}
    return Analysis(dict(peak), excess, grant_order, makespan, completed)
