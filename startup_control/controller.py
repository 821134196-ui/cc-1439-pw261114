"""启动名额控制器：把服务声明、依赖端报告、两段启动结果连成一条准入回路。

关键语义：
  * 准入即整段预留：一份租约持有声明中所有段的名额，保证被放行的实例
    走得完全程，不会走到一半才发现下游没名额。
  * 跨段部分释放：跨过第一段后释放该段依赖端的名额，后段名额继续持有。
  * 卡住不占位：每段有超时，到期租约被回收，名额回到池子；
    迟到的那段结果按过期租约拒绝，不会重复释放。
  * 重试幂等：同一实例同一时刻至多一份活跃租约；实例已持有或已排队时，
    重复 start() 直接返回现状，不会多占名额。
  * 等待队列按 (优先级降序, 到达序号升序) 扫描，能满足就放行、
    不能满足就留在队列里继续扫后面的——停顿的配置端不会堵住只用数据端的声明。
"""
from __future__ import annotations

from .clock import ManualClock
from .model import (
    Admission,
    DependencyReport,
    Event,
    Lease,
    LeaseState,
    ServiceDeclaration,
)
from .policies import QuotaPolicy


class _Request:
    __slots__ = ("instance", "service", "priority", "seq")

    def __init__(self, instance: str, service: str, priority: int, seq: int):
        self.instance = instance
        self.service = service
        self.priority = priority
        self.seq = seq


class AdmissionController:
    def __init__(self, policy: QuotaPolicy, clock: ManualClock):
        self._policy = policy
        self._clock = clock
        self._decls: dict[str, ServiceDeclaration] = {}
        self._live: dict[str, Lease] = {}        # instance -> 活跃租约
        self._history: dict[str, Lease] = {}     # instance -> 最近一份已终结租约
        self._queue: list[_Request] = []
        self._queued_by_instance: dict[str, _Request] = {}
        self._usage: dict[str, int] = {}
        self._peak: dict[str, int] = {}
        self._seq = 0
        self._lease_seq = 0
        self._stalled: frozenset[str] = frozenset()
        self.events: list[Event] = []

    # ---------------------------------------------------------------- 输入侧

    def declare(self, decl: ServiceDeclaration) -> None:
        if decl.service in self._decls:
            raise ValueError(f"服务重复声明: {decl.service}")
        self._decls[decl.service] = decl
        self._emit("declared", None, service=decl.service,
                   stages=[s.name for s in decl.stages], priority=decl.priority)

    def report(self, rep: DependencyReport) -> None:
        """依赖端报告到达：更新容量，停顿状态可能因此翻转，然后尝试排水。"""
        self._policy.on_report(rep, self._clock.now)
        self._emit("report_applied", None, dependency=rep.dependency,
                   max_inflight=rep.max_inflight, healthy=rep.healthy)
        self._refresh_stalls()
        self._drain()

    def start(self, instance: str, service: str) -> Admission:
        """申请启动名额。幂等：已持有租约或已在队列中时直接返回现状。"""
        if service not in self._decls:
            raise ValueError(f"未声明的服务: {service}")
        live = self._live.get(instance)
        if live is not None:
            self._emit("start_retry_ignored", instance,
                       lease_id=live.lease_id, reason="live_lease")
            return Admission(True, live.lease_id, None)
        if instance in self._queued_by_instance:
            self._emit("start_retry_ignored", instance, reason="already_queued")
            return Admission(False, None, self._queue_position(instance))
        decl = self._decls[service]
        self._seq += 1
        req = _Request(instance, service, decl.priority, self._seq)
        self._queue.append(req)
        self._queued_by_instance[instance] = req
        self._emit("queued", instance, service=service,
                   priority=decl.priority, seq=req.seq)
        self._drain()
        live = self._live.get(instance)
        if live is not None:
            return Admission(True, live.lease_id, None)
        return Admission(False, None, self._queue_position(instance))

    # ------------------------------------------------------------ 结果回报侧

    def advance(self, instance: str, *, lease_id: str | None = None) -> bool:
        """实例报告"跨过了一段"：部分释放该段名额，进入下一段；末段即完成。"""
        lease = self._live.get(instance)
        if lease is None or (lease_id is not None and lease.lease_id != lease_id):
            self._reject_late_result(instance, lease_id, "advance")
            return False
        decl = self._decls[lease.service]
        finished = decl.stages[lease.stage_index]
        released = self._policy.release_for_stage(decl, lease.stage_index)
        self._subtract_permits(lease, released)
        if lease.stage_index == len(decl.stages) - 1:
            self._terminate(lease, LeaseState.RELEASED)
            self._emit("completed", instance, lease_id=lease.lease_id,
                       service=lease.service)
        else:
            lease.stage_index += 1
            nxt = decl.stages[lease.stage_index]
            lease.expires_at = self._clock.now + nxt.timeout
            self._emit("advanced", instance, lease_id=lease.lease_id,
                       finished_stage=finished.name, released=released,
                       next_stage=nxt.name)
        self._drain()
        return True

    def fail(self, instance: str, *, lease_id: str | None = None,
             reason: str = "failed") -> bool:
        """实例报告启动失败：释放租约剩余全部名额。"""
        lease = self._live.get(instance)
        if lease is None or (lease_id is not None and lease.lease_id != lease_id):
            self._reject_late_result(instance, lease_id, "fail")
            return False
        self._terminate(lease, LeaseState.RELEASED)
        self._emit("failed", instance, lease_id=lease.lease_id, reason=reason)
        self._drain()
        return True

    # ---------------------------------------------------------------- 时钟

    def tick(self) -> None:
        """时钟推进：回收到期租约（卡住的实例不能永远占位），刷新停顿状态。"""
        now = self._clock.now
        for instance, lease in list(self._live.items()):
            if now >= lease.expires_at:
                freed = dict(lease.permits)
                stuck_stage = self._decls[lease.service].stages[lease.stage_index].name
                self._terminate(lease, LeaseState.EXPIRED)
                self._emit("expired", instance, lease_id=lease.lease_id,
                           freed=freed, stuck_stage=stuck_stage)
        self._refresh_stalls()
        self._drain()

    # ---------------------------------------------------------------- 内部

    def _drain(self) -> None:
        """按 (优先级降序, 到达序号升序) 扫描队列，能满足就放行。"""
        self._queue.sort(key=lambda r: (-r.priority, r.seq))
        for req in list(self._queue):
            decl = self._decls[req.service]
            permits = self._policy.permits_for(decl)
            if not self._fits(permits):
                continue
            self._grant(req, decl, permits)

    def _fits(self, permits: dict[str, int]) -> bool:
        now = self._clock.now
        return all(
            self._usage.get(pool, 0) + need <= self._policy.capacity_of(pool, now)
            for pool, need in permits.items()
        )

    def _grant(self, req: _Request, decl: ServiceDeclaration,
               permits: dict[str, int]) -> None:
        self._queue.remove(req)
        self._queued_by_instance.pop(req.instance, None)
        self._lease_seq += 1
        lease = Lease(
            lease_id=f"L{self._lease_seq}",
            instance=req.instance,
            service=req.service,
            permits=dict(permits),
            stage_index=0,
            granted_at=self._clock.now,
            expires_at=self._clock.now + decl.stages[0].timeout,
        )
        self._live[req.instance] = lease
        self._add_usage(permits)
        self._emit("granted", req.instance, lease_id=lease.lease_id,
                   service=req.service, permits=dict(permits),
                   stage=decl.stages[0].name)

    def _terminate(self, lease: Lease, state: LeaseState) -> None:
        self._subtract_permits(lease, dict(lease.permits))
        lease.state = state
        self._live.pop(lease.instance, None)
        self._history[lease.instance] = lease

    def _reject_late_result(self, instance: str, lease_id: str | None,
                            verb: str) -> None:
        past = self._history.get(instance)
        if past is not None:
            self._emit("stale_result_rejected", instance, lease_id=lease_id,
                       verb=verb, lease_state=past.state.value)
        else:
            self._emit("unknown_result_rejected", instance, lease_id=lease_id,
                       verb=verb)

    def _refresh_stalls(self) -> None:
        current = self._policy.stalled_pools(self._clock.now)
        for dep in sorted(current - self._stalled):
            self._emit("dependency_stalled", None, dependency=dep)
        for dep in sorted(self._stalled - current):
            self._emit("dependency_recovered", None, dependency=dep)
        self._stalled = current

    def _add_usage(self, permits: dict[str, int]) -> None:
        for pool, n in permits.items():
            self._usage[pool] = self._usage.get(pool, 0) + n
            self._peak[pool] = max(self._peak.get(pool, 0), self._usage[pool])

    def _subtract_permits(self, lease: Lease, released: dict[str, int]) -> None:
        for pool, n in released.items():
            held = lease.permits.get(pool, 0)
            freed = min(held, n)
            if freed:
                lease.permits[pool] = held - freed
                if lease.permits[pool] == 0:
                    del lease.permits[pool]
                self._usage[pool] -= freed
                if self._usage[pool] == 0:
                    del self._usage[pool]

    def _emit(self, kind: str, instance: str | None, **detail) -> None:
        self.events.append(Event(at=self._clock.now, kind=kind,
                                 instance=instance, detail=detail))

    # ---------------------------------------------------------------- 观测

    @property
    def now(self) -> float:
        return self._clock.now

    def capacity_of(self, pool: str) -> int:
        return self._policy.capacity_of(pool, self._clock.now)

    def usage_snapshot(self) -> dict[str, int]:
        return dict(self._usage)

    def peak_snapshot(self) -> dict[str, int]:
        return dict(self._peak)

    def live_lease(self, instance: str) -> Lease | None:
        return self._live.get(instance)

    def queue_snapshot(self) -> list[tuple[str, str]]:
        ordered = sorted(self._queue, key=lambda r: (-r.priority, r.seq))
        return [(r.instance, r.service) for r in ordered]

    def _queue_position(self, instance: str) -> int | None:
        for i, (inst, _) in enumerate(self.queue_snapshot()):
            if inst == instance:
                return i
        return None
