"""领域模型：服务声明、依赖端报告、租约、事件。

概念映射（题面 -> 代码）：
  启动名额        -> permit（按依赖端记账的占用单位）
  服务声明        -> ServiceDeclaration（几段启动、每段压哪个依赖端、权重、超时、优先级）
  依赖端报告      -> DependencyReport（依赖端自报可承受的并发上限与健康度）
  两段启动结果    -> 实例回报 advance()/fail()，驱动部分释放与队列排水
  租约            -> Lease（一次准入持有的全部名额；卡住会被过期回收）
"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field


class LeaseState(enum.Enum):
    LIVE = "live"            # 持有中
    RELEASED = "released"    # 正常结束（完成/失败主动释放）
    EXPIRED = "expired"      # 超时被控制器回收（卡住的实例不会永远占位）


@dataclass(frozen=True)
class StageSpec:
    """一段启动：压在哪个依赖端、占几个名额、这段最长允许多久。"""
    name: str
    dependency: str
    weight: int = 1
    timeout: float = 30.0

    def __post_init__(self):
        if self.weight < 1:
            raise ValueError("weight 必须 >= 1")
        if self.timeout <= 0:
            raise ValueError("timeout 必须 > 0")


@dataclass(frozen=True)
class ServiceDeclaration:
    """服务声明：启动要经过哪几段（按序），优先级越大越先放行。"""
    service: str
    stages: tuple[StageSpec, ...]
    priority: int = 0

    def __post_init__(self):
        if not self.stages:
            raise ValueError("至少声明一段启动")


def two_stage_declaration(
    service: str,
    *,
    config_weight: int = 1,
    data_weight: int = 1,
    priority: int = 0,
    config_timeout: float = 30.0,
    data_timeout: float = 30.0,
    config_dep: str = "config",
    data_dep: str = "data",
) -> ServiceDeclaration:
    """标准两段启动：①配置端取快照 ②数据端建连。"""
    return ServiceDeclaration(
        service=service,
        stages=(
            StageSpec("config_snapshot", config_dep, config_weight, config_timeout),
            StageSpec("data_connect", data_dep, data_weight, data_timeout),
        ),
        priority=priority,
    )


@dataclass(frozen=True)
class DependencyReport:
    """依赖端报告：我现在还能承受多少并发启动负载。"""
    dependency: str
    max_inflight: int
    healthy: bool = True


@dataclass(frozen=True)
class Event:
    """控制器发出的每一条状态变化，场景断言与启动顺序都从事件日志里读。"""
    at: float
    kind: str
    instance: str | None
    detail: dict = field(default_factory=dict, compare=True)


@dataclass(frozen=True)
class Admission:
    """start() 的返回值：要么已持有租约，要么在队列里（带位置）。"""
    granted: bool
    lease_id: str | None
    queue_position: int | None


@dataclass
class Lease:
    """一次准入发放的租约：持有整段路径的名额，跨段时部分释放。"""
    lease_id: str
    instance: str
    service: str
    permits: dict[str, int]     # 当前仍持有的名额：依赖端 -> 数量
    stage_index: int
    granted_at: float
    expires_at: float           # 当前段的死线，卡住超过即被回收
    state: LeaseState = LeaseState.LIVE
