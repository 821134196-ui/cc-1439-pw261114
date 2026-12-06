"""可重跑的场景：每个函数从零搭一个世界并跑到底，返回控制器（含事件日志）。

同样的输入永远得到同样的事件日志——测试靠重跑两次比对日志来锁定这一点。
"""
from __future__ import annotations

from .clock import ManualClock
from .controller import AdmissionController
from .model import DependencyReport, ServiceDeclaration, two_stage_declaration
from .policies import PerDependencyPolicy, QuotaPolicy
from .simulator import Analysis, InstanceScript, Simulator, analyze, attach_driver

# ---------------------------------------------------------------- 场景一：启动风暴
# 6 个实例同时扩容；配置端容量 2、数据端容量 3、节点余量 5。
# 固定并发按节点余量取值就会压垮依赖端；按安全值取值又比按依赖发放慢。

STORM_INSTANCES = 6
STORM_CONFIG_CAP = 2
STORM_DATA_CAP = 3
STORM_NODE_HEADROOM = 5          # 单看节点余量时会选出的固定并发数
# 固定并发想安全，只能按最窄的依赖端取值——而min(2,3)=2 正是配置端容量
STORM_SAFE_FIXED = min(STORM_CONFIG_CAP, STORM_DATA_CAP)
STORM_TRUE_CAPS = {"config": STORM_CONFIG_CAP, "data": STORM_DATA_CAP}
STORM_CONFIG_STAGE = 2.0
STORM_DATA_STAGE = 3.0


def storm_declaration() -> ServiceDeclaration:
    return two_stage_declaration(
        "web",
        config_timeout=30.0,
        data_timeout=30.0,
    )


def run_storm(policy: QuotaPolicy) -> tuple[AdmissionController, Analysis]:
    clock = ManualClock()
    controller = AdmissionController(policy, clock)
    decl = storm_declaration()
    controller.declare(decl)
    sim = Simulator(controller, clock)
    # 依赖端一次性报告余量（PerDependencyPolicy 的 ttl 给足，本场景不考停顿）
    sim.at(0, lambda: controller.report(
        DependencyReport("config", STORM_CONFIG_CAP)))
    sim.at(0, lambda: controller.report(
        DependencyReport("data", STORM_DATA_CAP)))
    scripts = [
        InstanceScript(
            instance=f"i{k}",
            service="web",
            start_at=0,
            attempts=((STORM_CONFIG_STAGE, STORM_DATA_STAGE),),
        )
        for k in range(STORM_INSTANCES)
    ]
    attach_driver(sim, scripts)
    sim.run(until=25)
    return controller, analyze(controller.events, [decl], STORM_TRUE_CAPS)


# -------------------------------------------------- 场景二：配置端停顿又恢复
# 配置端 t=0,2,4 正常报告，随后沉默（ttl=4，t=9 判定停顿），t=16 恢复报告。
# 数据端全程正常。web×6（优先级 0）t=0 到达，db×2（优先级 1）t=12 才到达——
# 恢复那一刻队列里既有早到的低优先级、也有晚到的高优先级，顺序必须按规则来。

STALL_TTL = 4.0
STALL_SILENCE_FROM = 6.0         # 最后一次正常报告在 t=4，之后沉默
STALL_RECOVER_AT = 16.0
STALL_TRUE_CAPS = {"config": 2, "data": 2}


def stall_declarations() -> list[ServiceDeclaration]:
    return [
        two_stage_declaration("web", priority=0,
                              config_timeout=30.0, data_timeout=30.0),
        two_stage_declaration("db", priority=1,
                              config_timeout=30.0, data_timeout=30.0),
    ]


def run_stall_recovery() -> tuple[AdmissionController, Analysis]:
    clock = ManualClock()
    policy = PerDependencyPolicy(report_ttl=STALL_TTL)
    controller = AdmissionController(policy, clock)
    decls = stall_declarations()
    for d in decls:
        controller.declare(d)
    sim = Simulator(controller, clock)

    for t in range(0, 31, 2):
        sim.at(t, lambda t=t: controller.report(
            DependencyReport("data", 2)))                      # 数据端全程正常
        if t < STALL_SILENCE_FROM or t >= STALL_RECOVER_AT:
            sim.at(t, lambda t=t: controller.report(
                DependencyReport("config", 2)))                # 配置端中间沉默

    scripts = [
        *(InstanceScript(f"i{k}", "web", start_at=0, attempts=((3.0, 2.0),))
          for k in range(6)),
        *(InstanceScript(f"db{k}", "db", start_at=12, attempts=((3.0, 2.0),))
          for k in range(2)),
    ]
    attach_driver(sim, scripts)
    sim.run(until=30)
    return controller, analyze(controller.events, decls, STALL_TRUE_CAPS)


# -------------------------------------------------- 场景三：卡住的实例 + 重试风暴
# 名额只有 1+1。stuck1 第一段就卡住，必须被过期回收，名额让给排队的 q1；
# 它迟到的段结果要被拒绝；重试后第二次尝试正常走完。
# r1 在排队和持约期间疯狂重试，任何时候都不能多占名额。

def run_stuck_retry() -> AdmissionController:
    clock = ManualClock()
    policy = PerDependencyPolicy(report_ttl=1e9)
    controller = AdmissionController(policy, clock)
    decl = two_stage_declaration("web", config_timeout=6.0, data_timeout=6.0)
    controller.declare(decl)
    sim = Simulator(controller, clock)
    sim.at(0, lambda: controller.report(DependencyReport("config", 1)))
    sim.at(0, lambda: controller.report(DependencyReport("data", 1)))

    scripts = [
        InstanceScript("stuck1", "web", start_at=0,
                       attempts=((None,), (1.0, 1.0)),  # 第一次卡住，重试后正常
                       retry_at=(10,)),
        InstanceScript("q1", "web", start_at=1, attempts=((1.0, 1.0),)),
        InstanceScript("r1", "web", start_at=2, attempts=((1.0, 1.0),),
                       retry_at=(3, 4, 5, 9)),          # 排队期、持约期都在重试
    ]
    attach_driver(sim, scripts)
    # stuck1 的租约 t=6 过期后，它在 t=9 才迟报第一段结果——必须按过期租约拒绝
    sim.at(9, lambda: controller.advance("stuck1"))
    sim.run(until=20)
    return controller
