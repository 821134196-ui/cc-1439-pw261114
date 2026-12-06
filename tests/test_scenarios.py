"""场景测试：可重跑的扩容剧本，检验两种策略对照、停顿-恢复顺序、重试不越限额。"""
from __future__ import annotations

import unittest
from collections import defaultdict

from startup_control import FixedConcurrencyPolicy, PerDependencyPolicy
from startup_control.scenarios import (
    STORM_NODE_HEADROOM,
    STORM_SAFE_FIXED,
    run_stall_recovery,
    run_storm,
    run_stuck_retry,
)


def max_live_per_instance(events) -> dict[str, int]:
    """从事件日志重放每个实例的活跃租约数峰值——重试安全的核心不变量。"""
    live: dict[str, int] = defaultdict(int)
    peak: dict[str, int] = defaultdict(int)
    for ev in events:
        if ev.kind == "granted":
            live[ev.instance] += 1
        elif ev.kind in ("completed", "failed", "expired"):
            live[ev.instance] -= 1
        peak[ev.instance] = max(peak[ev.instance], live[ev.instance])
    return peak


class TestStormComparison(unittest.TestCase):
    """同一 workload 跑三种名额策略，对照速度与安全。"""

    def test_fixed_at_node_headroom_overloads_dependencies(self):
        _, a = run_storm(FixedConcurrencyPolicy(STORM_NODE_HEADROOM))
        # 单看节点余量（5）放行：依赖端实际承受的并发超出其容量
        self.assertGreater(a.excess["config"], 0)
        self.assertGreater(a.excess["data"], 0)
        self.assertEqual(a.peak["config"], STORM_NODE_HEADROOM)

    def test_fixed_at_safe_value_is_slow(self):
        # 固定并发要安全只能取 min(各依赖端容量)=2：一个数字管不了两个依赖端
        _, a = run_storm(FixedConcurrencyPolicy(STORM_SAFE_FIXED))
        self.assertEqual(a.excess, {"config": 0, "data": 0})   # 安全
        self.assertEqual(a.makespan, 15)                        # 但慢

    def test_per_dependency_is_fast_and_safe(self):
        _, a = run_storm(PerDependencyPolicy(report_ttl=1e9))
        self.assertEqual(a.excess, {"config": 0, "data": 0})   # 不过载
        self.assertEqual(a.makespan, 12)                        # 比固定安全值快
        self.assertEqual(a.completed, 6)
        self.assertEqual(a.grant_order, [f"i{k}" for k in range(6)])

    def test_per_dependency_beats_fixed_safe_on_makespan(self):
        _, per_dep = run_storm(PerDependencyPolicy(report_ttl=1e9))
        _, fixed = run_storm(FixedConcurrencyPolicy(STORM_SAFE_FIXED))
        self.assertLess(per_dep.makespan, fixed.makespan)


class TestStallRecovery(unittest.TestCase):
    """配置端停顿又恢复：停顿时不发新名额、在途照常收尾，恢复后按规则排序。"""

    @classmethod
    def setUpClass(cls):
        cls.controller, cls.analysis = run_stall_recovery()

    def test_stall_and_recovery_detected(self):
        kinds = {(e.kind, e.detail.get("dependency")): e.at
                 for e in self.controller.events}
        self.assertEqual(kinds[("dependency_stalled", "config")], 9)
        self.assertEqual(kinds[("dependency_recovered", "config")], 16)

    def test_no_grants_while_config_stalled(self):
        granted_during = [e for e in self.controller.events
                          if e.kind == "granted" and 9 <= e.at < 16]
        self.assertEqual(granted_during, [])

    def test_inflight_stage2_finishes_during_stall(self):
        # 停顿不冻结在途实例：已跨过第一段的照常建连、完成
        completed = [e for e in self.controller.events
                     if e.kind == "completed" and 9 <= e.at < 16]
        self.assertEqual({e.instance for e in completed}, {"i2", "i3"})

    def test_startup_order_after_recovery(self):
        # 恢复后：高优先级的 db（虽晚到）先于早到的 web；同级按到达序
        granted = [e.instance for e in self.controller.events
                   if e.kind == "granted" and e.at >= 16]
        self.assertEqual(granted, ["db0", "db1", "i4", "i5"])

    def test_full_startup_order(self):
        self.assertEqual(
            self.analysis.grant_order,
            ["i0", "i1", "i2", "i3", "db0", "db1", "i4", "i5"])

    def test_never_overloaded(self):
        self.assertEqual(self.analysis.excess, {"config": 0, "data": 0})
        self.assertEqual(self.controller.usage_snapshot(), {})


class TestStuckAndRetry(unittest.TestCase):
    """卡住的实例被过期回收；重试无论多密集都不越过限额。"""

    @classmethod
    def setUpClass(cls):
        cls.controller = run_stuck_retry()

    def test_stuck_lease_expired_and_permits_reclaimed(self):
        expired = [e for e in self.controller.events if e.kind == "expired"]
        self.assertEqual(len(expired), 1)
        self.assertEqual(expired[0].instance, "stuck1")
        self.assertEqual(expired[0].at, 6)
        self.assertEqual(expired[0].detail["freed"], {"config": 1, "data": 1})
        # 卡住期间（t=6 回收后、重试前）stuck1 不占任何名额
        self.assertEqual(self.controller.usage_snapshot(), {})

    def test_late_result_from_stuck_instance_rejected(self):
        stale = [e for e in self.controller.events
                 if e.kind == "stale_result_rejected"]
        self.assertEqual(len(stale), 1)
        self.assertEqual(stale[0].instance, "stuck1")
        self.assertEqual(stale[0].detail["lease_state"], "expired")

    def test_queued_instance_got_reclaimed_slot(self):
        granted = {e.instance: e.at for e in self.controller.events
                   if e.kind == "granted"}
        self.assertEqual(granted["q1"], 6)   # stuck1 一过期，q1 立刻补位

    def test_retry_storm_never_exceeds_quota(self):
        events = self.controller.events
        # 限额只有 1+1，r1 重试了 4 次：任何实例同一时刻至多一份活跃租约
        self.assertEqual(max(max_live_per_instance(events).values()), 1)
        # 用量峰值从未越过容量
        self.assertEqual(self.controller.peak_snapshot(),
                         {"config": 1, "data": 1})
        # r1 的 5 次 start() 只换来 1 份租约
        granted_r1 = [e for e in events
                      if e.kind == "granted" and e.instance == "r1"]
        self.assertEqual(len(granted_r1), 1)
        ignored = [e for e in events if e.kind == "start_retry_ignored"
                   and e.instance == "r1"]
        self.assertEqual(len(ignored), 4)

    def test_retry_after_expiry_gets_fresh_lease_and_finishes(self):
        granted = [e for e in self.controller.events
                   if e.kind == "granted" and e.instance == "stuck1"]
        self.assertEqual(len(granted), 2)                    # 过期后重试拿到新租约
        self.assertNotEqual(granted[0].detail["lease_id"],
                            granted[1].detail["lease_id"])
        completed = [e.instance for e in self.controller.events
                     if e.kind == "completed"]
        self.assertEqual(sorted(completed), ["q1", "r1", "stuck1"])


class TestRerunnable(unittest.TestCase):
    """场景必须能原样重跑：跑两遍，事件日志逐条相同。"""

    def test_all_scenarios_deterministic(self):
        for run in (lambda: run_storm(PerDependencyPolicy(report_ttl=1e9)),
                    lambda: run_storm(FixedConcurrencyPolicy(5)),
                    run_stall_recovery,
                    run_stuck_retry):
            first = run()
            second = run()
            c1 = first[0] if isinstance(first, tuple) else first
            c2 = second[0] if isinstance(second, tuple) else second
            self.assertEqual(c1.events, c2.events)


if __name__ == "__main__":
    unittest.main()
