"""对照实验与停顿-恢复时间线：python -m startup_control.compare

输出三块：
1. 固定并发（按节点余量 / 按安全值） vs 按依赖发放 的启动风暴对照表；
2. 配置端停顿又恢复时的完整时间线与恢复后的启动顺序；
3. 重跑一致性校验（同一场景跑两遍，事件日志必须逐条相同）。
"""
from __future__ import annotations

from .policies import FixedConcurrencyPolicy, PerDependencyPolicy
from .scenarios import (
    STORM_CONFIG_CAP,
    STORM_DATA_CAP,
    STORM_NODE_HEADROOM,
    STORM_SAFE_FIXED,
    STORM_TRUE_CAPS,
    run_stall_recovery,
    run_storm,
)


def _fmt_peak(analysis, caps) -> str:
    parts = []
    for dep, cap in caps.items():
        peak = analysis.peak.get(dep, 0)
        mark = "超载!" if peak > cap else "ok"
        parts.append(f"{dep} {peak}/{cap} {mark}")
    return "  ".join(parts)


def storm_table() -> str:
    rows = []
    variants = [
        (f"固定并发@节点余量{STORM_NODE_HEADROOM}",
         FixedConcurrencyPolicy(STORM_NODE_HEADROOM)),
        (f"固定并发@安全值{STORM_SAFE_FIXED}(=最窄依赖端)",
         FixedConcurrencyPolicy(STORM_SAFE_FIXED)),
        ("按依赖分别发放", PerDependencyPolicy(report_ttl=1e9)),
    ]
    for name, policy in variants:
        _, analysis = run_storm(policy)
        excess = {k: v for k, v in analysis.excess.items() if v > 0}
        excess_s = "无" if not excess else "  ".join(
            f"{k}+{v}" for k, v in excess.items())
        rows.append((name, f"{analysis.makespan:.0f} tick",
                     _fmt_peak(analysis, STORM_TRUE_CAPS), excess_s))

    width = max(len(r[0]) for r in rows)
    lines = [
        f"启动风暴：6 实例同时扩容（配置段 2 tick + 数据段 3 tick）；"
        f"配置端容量 {STORM_CONFIG_CAP}、数据端容量 {STORM_DATA_CAP}、"
        f"节点余量 {STORM_NODE_HEADROOM}",
        f"{'策略':<{width}}  {'完成耗时':<9}  {'依赖端实际峰值/容量':<28}  超载",
    ]
    lines += [f"{n:<{width}}  {t:<9}  {p:<28}  {e}" for n, t, p, e in rows]
    return "\n".join(lines)


def stall_timeline() -> str:
    controller, analysis = run_stall_recovery()
    interesting = {"granted", "advanced", "completed", "expired",
                   "dependency_stalled", "dependency_recovered"}
    lines = [
        "配置端停顿-恢复时间线（配置/数据容量各 2；web×6 优先级0 于 t=0 到达，"
        "db×2 优先级1 于 t=12 到达；配置端 t=6..15 停止报告，t=16 恢复）",
    ]
    for ev in controller.events:
        if ev.kind not in interesting:
            continue
        who = ev.instance or ev.detail.get("dependency", "")
        extra = ""
        if ev.kind == "granted":
            extra = f"租约{ev.detail['lease_id']} 名额{ev.detail['permits']}"
        elif ev.kind == "advanced":
            extra = f"释放{ev.detail['released']} -> {ev.detail['next_stage']}"
        lines.append(f"  t={ev.at:<5.0f} {ev.kind:<22} {who:<5} {extra}")
    recovered_at = next(
        (ev.at for ev in controller.events if ev.kind == "dependency_recovered"),
        None,
    )
    after = [ev.instance for ev in controller.events
             if ev.kind == "granted" and recovered_at is not None
             and ev.at >= recovered_at]
    lines.append(f"恢复后启动顺序: {' -> '.join(after)}")
    lines.append(f"全程启动顺序:   {' -> '.join(analysis.grant_order)}")
    return "\n".join(lines)


def rerun_check() -> str:
    a, _ = run_storm(PerDependencyPolicy(report_ttl=1e9))
    b, _ = run_storm(PerDependencyPolicy(report_ttl=1e9))
    same = a.events == b.events
    c1, _ = run_stall_recovery()
    c2, _ = run_stall_recovery()
    same = same and c1.events == c2.events
    return f"重跑一致性: 两个场景各跑两遍，事件日志逐条相同 -> {same}"


def main() -> None:
    print(storm_table())
    print()
    print(stall_timeline())
    print()
    print(rerun_check())


if __name__ == "__main__":
    main()
