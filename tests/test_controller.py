"""控制器单元测试：幂等、部分释放、过期回收、停顿容量、队列顺序。"""
from __future__ import annotations

import unittest

from startup_control import (
    AdmissionController,
    DependencyReport,
    FixedConcurrencyPolicy,
    ManualClock,
    PerDependencyPolicy,
    ServiceDeclaration,
    StageSpec,
    two_stage_declaration,
)


def make_controller(policy=None, **decl_kwargs):
    clock = ManualClock()
    controller = AdmissionController(policy or PerDependencyPolicy(report_ttl=10),
                                     clock)
    decl = two_stage_declaration("web", **decl_kwargs)
    controller.declare(decl)
    return controller, clock, decl


def report(controller, dep, n, healthy=True):
    controller.report(DependencyReport(dep, n, healthy))


class TestDeclareAndStart(unittest.TestCase):
    def test_duplicate_declare_rejected(self):
        c, _, decl = make_controller()
        with self.assertRaises(ValueError):
            c.declare(decl)

    def test_start_unknown_service_rejected(self):
        c, _, _ = make_controller()
        with self.assertRaises(ValueError):
            c.start("x", "ghost")

    def test_no_report_no_grant(self):
        # 依赖端从未报告 -> 容量按 0 处理（fail-safe），一个都放不进去
        c, _, _ = make_controller()
        adm = c.start("i0", "web")
        self.assertFalse(adm.granted)
        self.assertEqual(c.queue_snapshot(), [("i0", "web")])


class TestIdempotentStart(unittest.TestCase):
    def test_retry_while_live_returns_same_lease(self):
        c, _, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 1)
        a1 = c.start("i0", "web")
        a2 = c.start("i0", "web")
        a3 = c.start("i0", "web")
        self.assertTrue(a1.granted and a2.granted and a3.granted)
        self.assertEqual(a1.lease_id, a2.lease_id)
        self.assertEqual(a2.lease_id, a3.lease_id)
        granted = [e for e in c.events if e.kind == "granted"]
        self.assertEqual(len(granted), 1)  # 重试没有多发名额
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 1})

    def test_retry_while_queued_does_not_duplicate(self):
        c, _, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")           # 占满 1+1
        c.start("i1", "web")           # 排队
        pos1 = c.start("i1", "web")    # 重试：仍在队列，不重复排队
        pos2 = c.start("i1", "web")
        self.assertFalse(pos1.granted)
        self.assertEqual(pos1.queue_position, pos2.queue_position)
        self.assertEqual(c.queue_snapshot(), [("i1", "web")])


class TestPartialRelease(unittest.TestCase):
    def test_crossing_stage1_releases_config_permit_only(self):
        c, _, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 1})
        c.advance("i0")                # 跨过第一段
        self.assertEqual(c.usage_snapshot(), {"data": 1})  # 配置端名额已释放
        c.advance("i0")                # 跨过第二段 = 完成
        self.assertEqual(c.usage_snapshot(), {})

    def test_partial_release_lets_next_instance_start_stage1(self):
        # 配置 1 / 数据 2：i0 进入数据段后释放配置端名额，
        # i1 凭刚释放的配置端名额 + 数据端余量被放行（流水线搭上了）
        c, _, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 2)
        c.start("i0", "web")
        c.start("i1", "web")
        self.assertIsNone(c.live_lease("i1"))
        c.advance("i0")
        self.assertIsNotNone(c.live_lease("i1"))  # i1 被放行进入第一段
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 2})

    def test_weights_are_charged_per_dependency(self):
        c, clock, _ = make_controller(data_weight=2)
        report(c, "config", 5)
        report(c, "data", 3)
        c.start("i0", "web")           # 占 config1 + data2
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 2})
        c.start("i1", "web")           # data 2+2=4 > 3，放不下
        self.assertIsNone(c.live_lease("i1"))
        c.advance("i0")                # 释放 config，data 仍占 2
        self.assertEqual(c.usage_snapshot(), {"data": 2})
        self.assertIsNone(c.live_lease("i1"))  # 数据端还是放不下
        c.advance("i0")                # i0 完成，data 释放
        self.assertIsNotNone(c.live_lease("i1"))


class TestExpiry(unittest.TestCase):
    def test_stuck_instance_lease_expires_and_frees_permits(self):
        c, clock, _ = make_controller(config_timeout=5)
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")           # 卡住：永不 advance
        c.start("i1", "web")           # 排队
        clock.advance_to(4)
        c.tick()
        self.assertIsNotNone(c.live_lease("i0"))   # 还没到死线
        clock.advance_to(5)
        c.tick()                                    # 到点即回收
        self.assertIsNone(c.live_lease("i0"))
        self.assertIsNotNone(c.live_lease("i1"))   # 名额让给了 i1
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 1})
        expired = [e for e in c.events if e.kind == "expired"]
        self.assertEqual(expired[0].detail["stuck_stage"], "config_snapshot")

    def test_late_result_on_expired_lease_rejected_without_double_free(self):
        c, clock, _ = make_controller(config_timeout=5)
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")
        clock.advance_to(6)
        c.tick()                                    # i0 的租约已过期回收
        c.start("i1", "web")                        # 名额被 i1 拿走
        ok = c.advance("i0")                        # i0 迟到的段结果
        self.assertFalse(ok)
        self.assertEqual(c.usage_snapshot(), {"config": 1, "data": 1})  # 没重复释放
        kinds = [e.kind for e in c.events]
        self.assertIn("stale_result_rejected", kinds)

    def test_stuck_in_stage2_expires_too(self):
        c, clock, _ = make_controller(config_timeout=5, data_timeout=3)
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")
        clock.advance_to(2)
        c.advance("i0")                # 进入数据段，死线重置为 t=5
        clock.advance_to(5)
        c.tick()
        self.assertIsNone(c.live_lease("i0"))
        self.assertEqual(c.usage_snapshot(), {})
        expired = [e for e in c.events if e.kind == "expired"]
        self.assertEqual(expired[0].detail["stuck_stage"], "data_connect")
        self.assertEqual(expired[0].detail["freed"], {"data": 1})  # 只释放剩余部分

    def test_fail_releases_everything(self):
        c, _, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")
        c.start("i1", "web")
        c.fail("i0", reason="snapshot_crc")
        self.assertIsNotNone(c.live_lease("i1"))
        failed = [e for e in c.events if e.kind == "failed"]
        self.assertEqual(failed[0].detail["reason"], "snapshot_crc")


class TestDependencyReports(unittest.TestCase):
    def test_stale_report_zeroes_capacity_for_new_grants(self):
        c, clock, _ = make_controller()
        report(c, "config", 2)
        report(c, "data", 2)
        clock.advance_to(11)           # ttl=10，报告已过期
        c.tick()
        self.assertEqual(c.capacity_of("config"), 0)
        adm = c.start("i0", "web")
        self.assertFalse(adm.granted)

    def test_existing_lease_survives_stall(self):
        c, clock, _ = make_controller()
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("i0", "web")
        clock.advance_to(11)           # 报告停滞 -> 停顿
        c.tick()
        self.assertIsNotNone(c.live_lease("i0"))   # 在途租约不受影响
        kinds = [e.kind for e in c.events]
        self.assertIn("dependency_stalled", kinds)
        report(c, "config", 1)         # 恢复报告
        self.assertIn("dependency_recovered",
                      [e.kind for e in c.events])

    def test_unhealthy_report_blocks_but_recovery_restores(self):
        c, _, _ = make_controller()
        report(c, "config", 2, healthy=False)
        report(c, "data", 2)
        self.assertEqual(c.capacity_of("config"), 0)
        report(c, "config", 2, healthy=True)
        self.assertEqual(c.capacity_of("config"), 2)

    def test_static_cap_clamps_report(self):
        clock = ManualClock()
        c = AdmissionController(
            PerDependencyPolicy(report_ttl=10, static_caps={"config": 1}), clock)
        c.declare(two_stage_declaration("web"))
        report(c, "config", 9)
        report(c, "data", 9)
        self.assertEqual(c.capacity_of("config"), 1)   # 静态上限压住
        self.assertEqual(c.capacity_of("data"), 9)

    def test_fixed_policy_ignores_reports(self):
        clock = ManualClock()
        c = AdmissionController(FixedConcurrencyPolicy(2), clock)
        c.declare(two_stage_declaration("web"))
        report(c, "config", 0, healthy=False)          # 依赖端喊停也听不见
        a = c.start("i0", "web")
        self.assertTrue(a.granted)                      # 照样放行——这正是问题
        self.assertEqual(c.capacity_of("global"), 2)


class TestQueueOrder(unittest.TestCase):
    def test_priority_then_arrival(self):
        clock = ManualClock()
        c = AdmissionController(PerDependencyPolicy(report_ttl=10), clock)
        c.declare(two_stage_declaration("web", priority=0))
        c.declare(two_stage_declaration("db", priority=1))
        report(c, "config", 1)
        report(c, "data", 1)
        c.start("w0", "web")           # 占满
        c.start("w1", "web")           # 排队（先到，低优先级）
        c.start("d0", "db")            # 排队（后到，高优先级）
        c.advance("w0")
        c.advance("w0")                # w0 完成，腾出一个位置
        self.assertIsNotNone(c.live_lease("d0"))   # 高优先级先补位
        self.assertIsNone(c.live_lease("w1"))

    def test_stalled_dependency_does_not_block_unrelated_service(self):
        clock = ManualClock()
        c = AdmissionController(PerDependencyPolicy(report_ttl=10), clock)
        c.declare(two_stage_declaration("web"))                    # 要配置端
        c.declare(ServiceDeclaration("metrics", (                  # 只要数据端
            StageSpec("data_connect", "data"),)))
        report(c, "config", 1, healthy=False)                      # 配置端停顿
        report(c, "data", 1)
        a_web = c.start("w0", "web")
        a_met = c.start("m0", "metrics")
        self.assertFalse(a_web.granted)    # 被停顿的配置端挡住
        self.assertTrue(a_met.granted)     # 只用数据端的照常放行


if __name__ == "__main__":
    unittest.main()
