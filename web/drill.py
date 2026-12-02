"""限时抓取超时演练的编排器（web 侧，进程内单例）。

一场演练（DrillSession）由值班员选定**一台**实例与**持续秒数 D** 启动，
同一时刻全局只允许一场；任意时刻最多一台实例的 /metrics 被卡住。

转移（transfer）的交接状态机
=============================
值班员把演练转到另一台时，``_run_handover`` 严格按以下顺序推进，保证
两台不会同时卡 /metrics：

1. 向原目标发送带 segment token 的解除指令；可模拟「解除回执丢失」
   （实例已执行解除，但 HTTP 响应被拖到调用方超时之后）；
2. 轮询原实例 ``/control/drill/state`` 并用短超时探针抓取 /metrics，
   **确认原实例已恢复**即立即进入下一步；
3. 若始终无法确认（回执丢失且状态探针也不可用等），则一直等到原段
   记录的截止时刻 + 宽限——实例端看门狗到期会自行放行；
4. 原目标确保放行后，向另一台武装一个**同样持续 D 秒**的新段。

启动指令携带绝对 ``expires_at``；实例端在送达时若发现已到期会直接丢弃
（见 sample_instance/app.py 的 DrillController.arm）。

页面通过 ``GET /api/drill/status`` 只读快照每秒轮询，可显示当前目标、
交接阶段与等待原因；所有异步推进都在后台任务中完成。
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

import httpx

from .scraper import InstanceConfig

# 会话/段相位
PHASE_IDLE = "idle"
PHASE_RUNNING = "running"
PHASE_HANDING_OVER = "handing_over"
PHASE_COMPLETED = "completed"   # 当前段自然到期，目标自行恢复，整场结束
PHASE_STOPPED = "stopped"       # 值班员主动解除
PHASE_DISCARDED = "discarded"   # 首条开启指令送达时已到期，被实例丢弃
PHASE_FAILED = "failed"

TERMINAL_PHASES = {
    PHASE_COMPLETED,
    PHASE_STOPPED,
    PHASE_DISCARDED,
    PHASE_FAILED,
}

# 交接阶段（页面据此显示等待状态）
STAGE_RELEASE = "release"
STAGE_WAIT_RECEIPT = "waiting_receipt"
STAGE_RECEIPT_LOST = "receipt_lost"
STAGE_CONFIRM = "confirm"
STAGE_CONFIRMING = "confirming"
STAGE_RECOVERED = "recovered"
STAGE_DEADLINE = "deadline"
STAGE_ARM_NEXT = "arm_next"
STAGE_DONE = "done"
STAGE_STOPPED = "stopped"
STAGE_ERROR = "error"
STAGE_ARM_FAILED = "arm_failed"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError:
        return default


class DrillError(Exception):
    """可直接映射为 HTTP 状态码的演练编排错误。"""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.message = message


@dataclass
class Segment:
    segment_id: str
    token: str
    instance_id: str
    duration: float
    started_at_iso: str
    deadline_iso: str
    deadline_mono: float
    armed: bool = False

    def to_dict(self) -> dict:
        return {
            "segment_id": self.segment_id,
            "token": self.token,
            "instance_id": self.instance_id,
            "duration_seconds": self.duration,
            "started_at": self.started_at_iso,
            "deadline_at": self.deadline_iso,
            "remaining_seconds": round(
                max(0.0, self.deadline_mono - time.monotonic()), 2
            ),
            "armed": self.armed,
        }


@dataclass
class Handover:
    from_instance_id: str
    to_instance_id: str
    lose_receipt: bool
    stage: str = STAGE_RELEASE
    message: str = "准备交接…"
    receipt_received: Optional[bool] = None
    attempts: int = 0
    started_at_iso: str = field(default_factory=_now_iso)
    updated_at_iso: str = field(default_factory=_now_iso)

    def set_stage(self, stage: str, message: str) -> None:
        self.stage = stage
        self.message = message
        self.updated_at_iso = _now_iso()

    def to_dict(self) -> dict:
        return {
            "stage": self.stage,
            "message": self.message,
            "from_instance_id": self.from_instance_id,
            "to_instance_id": self.to_instance_id,
            "lose_receipt": self.lose_receipt,
            "receipt_received": self.receipt_received,
            "attempts": self.attempts,
            "started_at": self.started_at_iso,
            "updated_at": self.updated_at_iso,
        }


@dataclass
class DrillEvent:
    ts: str
    kind: str
    message: str
    instance_id: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "ts": self.ts,
            "kind": self.kind,
            "message": self.message,
            "instance_id": self.instance_id,
        }


@dataclass
class DrillSession:
    session_id: str
    duration: float
    created_at_iso: str = field(default_factory=_now_iso)
    phase: str = PHASE_RUNNING
    current: Optional[Segment] = None
    handover: Optional[Handover] = None
    events: list[DrillEvent] = field(default_factory=list)
    segment_count: int = 0

    def add_event(
        self, kind: str, message: str, instance_id: Optional[str] = None
    ) -> DrillEvent:
        event = DrillEvent(
            ts=_now_iso(), kind=kind, message=message, instance_id=instance_id
        )
        self.events.append(event)
        return event


@dataclass
class _ReleaseReceipt:
    received: bool
    detail: str


class DrillManager:
    """管理单场演练的生命周期与跨实例交接。"""

    def __init__(
        self,
        configs: list[InstanceConfig],
        *,
        control_timeout: Optional[float] = None,
        release_timeout: Optional[float] = None,
        confirm_timeout: Optional[float] = None,
        poll_interval: Optional[float] = None,
        grace: Optional[float] = None,
        reconcile_interval: float = 1.0,
    ) -> None:
        self._configs = list(configs)
        self.control_timeout = control_timeout or _env_float(
            "DRILL_CONTROL_TIMEOUT_SECONDS", 4.0
        )
        self.release_timeout = release_timeout or _env_float(
            "DRILL_RELEASE_TIMEOUT_SECONDS", 5.0
        )
        self.confirm_timeout = confirm_timeout or _env_float(
            "DRILL_CONFIRM_TIMEOUT_SECONDS", 2.0
        )
        self.poll_interval = poll_interval or _env_float(
            "DRILL_POLL_INTERVAL_SECONDS", 0.25
        )
        self.grace = grace if grace is not None else _env_float(
            "DRILL_RECOVERY_GRACE_SECONDS", 0.5
        )
        self.reconcile_interval = reconcile_interval

        self.session: Optional[DrillSession] = None
        self._stop_event: Optional[asyncio.Event] = None
        self._handover_task: Optional[asyncio.Task] = None
        self._reconcile_task: Optional[asyncio.Task] = None
        # 最近一次各实例 /control/drill/state 快照（供状态页展示）
        self._live: dict[str, dict] = {}

    # ---------------- 配置/序列化 ----------------
    def _cfg(self, instance_id: str) -> InstanceConfig:
        for cfg in self._configs:
            if cfg.instance_id == instance_id:
                return cfg
        raise DrillError(404, f"未知实例 {instance_id}")

    def _cfg_or_none(self, instance_id: str) -> Optional[InstanceConfig]:
        for cfg in self._configs:
            if cfg.instance_id == instance_id:
                return cfg
        return None

    def _other_id(self, instance_id: str) -> str:
        for cfg in self._configs:
            if cfg.instance_id != instance_id:
                return cfg.instance_id
        raise DrillError(500, "至少需要两台样例实例")

    def status_dict(self) -> dict:
        s = self.session
        instances = []
        for cfg in self._configs:
            instances.append(
                {
                    "instance_id": cfg.instance_id,
                    "base_url": cfg.base_url,
                    "live": self._live.get(cfg.instance_id),
                }
            )
        if s is None:
            return {
                "phase": PHASE_IDLE,
                "session_id": None,
                "duration_seconds": None,
                "created_at": None,
                "current": None,
                "handover": None,
                "events": [],
                "instances": instances,
                "actions": {
                    "start": True,
                    "transfer": False,
                    "stop": False,
                },
            }
        return {
            "phase": s.phase,
            "session_id": s.session_id,
            "duration_seconds": s.duration,
            "created_at": s.created_at_iso,
            "current": s.current.to_dict() if s.current else None,
            "handover": s.handover.to_dict() if s.handover else None,
            "events": [e.to_dict() for e in s.events[-30:]],
            "instances": instances,
            "actions": {
                "start": s.phase in TERMINAL_PHASES or s.phase == PHASE_IDLE,
                "transfer": s.phase == PHASE_RUNNING,
                "stop": s.phase in (PHASE_RUNNING, PHASE_HANDING_OVER),
            },
        }

    # ---------------- 生命周期任务 ----------------
    async def astart(self) -> None:
        await self._ensure_reconcile()

    async def aclose(self) -> None:
        for task in (self._handover_task, self._reconcile_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        self._handover_task = None
        self._reconcile_task = None

    async def _ensure_reconcile(self) -> None:
        if self._reconcile_task is None or self._reconcile_task.done():
            self._reconcile_task = asyncio.create_task(self._reconcile_loop())

    async def _reconcile_loop(self) -> None:
        while True:
            await asyncio.sleep(self.reconcile_interval)
            try:
                s = self.session
                if s is None:
                    continue
                await self._refresh_live()
                # 运行中的段到达记录截止（+宽限）后，实例看门狗必已到期
                # 自行恢复，整场演练自然结束。
                if s.phase == PHASE_RUNNING and s.current is not None:
                    seg = s.current
                    if time.monotonic() >= seg.deadline_mono + self.grace:
                        s.phase = PHASE_COMPLETED
                        s.add_event(
                            "expired",
                            f"演练段持续 {seg.duration:g}s 到期，"
                            f"{seg.instance_id} 已自行恢复，等待中的抓取已放行",
                            seg.instance_id,
                        )
            except asyncio.CancelledError:
                raise
            except Exception:
                # 对账循环不能因单次查询异常退出
                continue

    async def _refresh_live(self) -> None:
        for cfg in self._configs:
            try:
                async with httpx.AsyncClient(timeout=2.0) as client:
                    resp = await client.get(
                        f"{cfg.base_url.rstrip('/')}/control/drill/state"
                    )
                    resp.raise_for_status()
                    self._live[cfg.instance_id] = resp.json()
            except httpx.HTTPError:
                self._live[cfg.instance_id] = {"active": None, "reachable": False}

    # ---------------- 对实例的协议调用（可在单测中替换） ----------------
    async def _arm(self, cfg: InstanceConfig, seg: Segment) -> dict:
        try:
            async with httpx.AsyncClient(timeout=self.control_timeout) as client:
                resp = await client.post(
                    f"{cfg.base_url.rstrip('/')}/control/drill/arm",
                    params={
                        "token": seg.token,
                        "duration_seconds": seg.duration,
                        "expires_at": seg.deadline_iso,
                    },
                )
                resp.raise_for_status()
                return resp.json()
        except httpx.HTTPError as exc:
            raise DrillError(
                502, f"向 {cfg.instance_id} 发送开启指令失败: {exc!r}"
            ) from exc

    async def _release(
        self,
        cfg: InstanceConfig,
        token: str,
        lose_receipt: bool = False,
        *,
        timeout: Optional[float] = None,
    ) -> _ReleaseReceipt:
        params: dict[str, str] = {"token": token}
        if lose_receipt:
            params["lose_receipt"] = "true"
        try:
            async with httpx.AsyncClient(
                timeout=timeout or self.release_timeout
            ) as client:
                resp = await client.post(
                    f"{cfg.base_url.rstrip('/')}/control/drill/release",
                    params=params,
                )
                resp.raise_for_status()
                return _ReleaseReceipt(True, "解除回执已收到")
        except httpx.TimeoutException as exc:
            return _ReleaseReceipt(False, f"等待解除回执超时: {exc!r}")
        except httpx.HTTPError as exc:
            return _ReleaseReceipt(False, f"解除请求未获回执: {exc!r}")

    async def _confirm_recovered(self, cfg: InstanceConfig) -> bool:
        """确认实例演练已解除且 /metrics 能正常响应。"""
        base = cfg.base_url.rstrip("/")
        try:
            async with httpx.AsyncClient(timeout=self.confirm_timeout) as client:
                resp = await client.get(f"{base}/control/drill/state")
                resp.raise_for_status()
                state = resp.json()
                if state.get("active"):
                    return False
                metrics = await client.get(f"{base}/metrics")
                metrics.raise_for_status()
                return cfg.metric_name in metrics.text
        except httpx.HTTPError:
            return False

    # ---------------- 对外操作 ----------------
    async def start(self, instance_id: str, duration: float) -> dict:
        cfg = self._cfg(instance_id)
        session = self.session
        if session is not None and session.phase in (
            PHASE_RUNNING,
            PHASE_HANDING_OVER,
        ):
            raise DrillError(
                409, "已有一场限时演练正在进行（一次只跑一场），请先解除或等待其结束"
            )
        if not (1.0 <= float(duration) <= 3600.0):
            raise DrillError(422, "持续秒数需在 1~3600 之间")

        await self._ensure_reconcile()
        new_session = DrillSession(
            session_id=f"drill-{uuid.uuid4().hex[:10]}",
            duration=float(duration),
        )
        self.session = new_session
        self._stop_event = asyncio.Event()

        seg = self._build_segment(cfg.instance_id, new_session.duration, 1)
        new_session.current = seg
        new_session.segment_count = 1
        new_session.add_event(
            "start",
            f"启动演练：目标 {cfg.instance_id}，持续 {new_session.duration:g}s",
            cfg.instance_id,
        )

        try:
            arm = await self._arm(cfg, seg)
        except DrillError:
            new_session.phase = PHASE_FAILED
            new_session.add_event(
                "arm_error", "开启指令发送失败，演练未启动", cfg.instance_id
            )
            raise

        if not arm.get("armed"):
            reason = arm.get("reason") or "rejected"
            if arm.get("discarded") or reason == "expired_delivery":
                # 开启指令送达时已到期：直接丢弃，不武装、不重试
                new_session.phase = PHASE_DISCARDED
                new_session.add_event(
                    "arm_discarded",
                    "开启指令送达时若已到期，直接丢弃：实例未武装 /metrics 卡顿",
                    cfg.instance_id,
                )
                return self.status_dict()
            new_session.phase = PHASE_FAILED
            new_session.add_event(
                "arm_rejected", f"实例拒绝开启演练：{reason}", cfg.instance_id
            )
            raise DrillError(502, f"实例 {cfg.instance_id} 拒绝开启演练：{reason}")

        seg.armed = True
        new_session.phase = PHASE_RUNNING
        new_session.add_event(
            "armed",
            f"{cfg.instance_id} 的 /metrics 开始限时卡顿 {new_session.duration:g}s；"
            f"/work 不受影响",
            cfg.instance_id,
        )
        # 立即对账一次，让状态接口/页面芯片马上拿到该实例的活跃快照
        await self._refresh_live()
        return self.status_dict()

    async def transfer(
        self, target_instance_id: Optional[str] = None, lose_receipt: bool = False
    ) -> dict:
        s = self.session
        if s is None or s.phase != PHASE_RUNNING or s.current is None:
            raise DrillError(
                409, "当前没有进行中的演练段，无法转移；请先启动一场演练"
            )
        current_id = s.current.instance_id
        if target_instance_id:
            target_id = self._cfg(target_instance_id).instance_id
        else:
            target_id = self._other_id(current_id)
        if target_id == current_id:
            raise DrillError(400, "转移目标必须是另一台样例实例")
        if self._handover_task is not None and not self._handover_task.done():
            raise DrillError(409, "上一次转移交接仍在进行中，请等待状态更新")

        handover = Handover(
            from_instance_id=current_id,
            to_instance_id=target_id,
            lose_receipt=bool(lose_receipt),
            stage=STAGE_RELEASE,
            message=f"准备向 {current_id} 发送解除指令…",
        )
        s.handover = handover
        s.phase = PHASE_HANDING_OVER
        s.add_event(
            "transfer_request",
            f"值班员请求把演练从 {current_id} 转到 {target_id}"
            + ("（本次模拟解除回执丢失）" if lose_receipt else ""),
            current_id,
        )
        stop_event = self._stop_event or asyncio.Event()
        self._handover_task = asyncio.create_task(
            self._run_handover(s, s.current, target_id, bool(lose_receipt), stop_event)
        )
        return self.status_dict()

    async def stop(self) -> dict:
        s = self.session
        if s is None:
            return self.status_dict()
        if s.phase in TERMINAL_PHASES:
            return self.status_dict()

        if self._stop_event is not None:
            self._stop_event.set()
        task = self._handover_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        self._handover_task = None

        # 兜底幂等解除当前段（token 栅栏保证不会误放交接后的新段）
        if s.current is not None and s.current.armed:
            cfg = self._cfg_or_none(s.current.instance_id)
            if cfg is not None:
                with contextlib.suppress(Exception):
                    await self._release(cfg, s.current.token, False, timeout=1.5)

        s.phase = PHASE_STOPPED
        if s.handover is not None and s.handover.stage not in (
            STAGE_DONE,
            STAGE_STOPPED,
        ):
            s.handover.set_stage(STAGE_STOPPED, "值班员解除演练，交接中止")
        s.add_event(
            "stop",
            "值班员解除演练：当前卡顿段立即放行，仍在等待的抓取全部恢复",
            s.current.instance_id if s.current else None,
        )
        await self._refresh_live()
        return self.status_dict()

    # ---------------- 交接后台任务 ----------------
    def _build_segment(
        self, instance_id: str, duration: float, number: int
    ) -> Segment:
        session_id = self.session.session_id if self.session else "drill"
        started = datetime.now(timezone.utc)
        deadline = started + timedelta(seconds=duration)
        return Segment(
            segment_id=f"{session_id}-seg{number}",
            token=f"seg-{uuid.uuid4().hex[:12]}",
            instance_id=instance_id,
            duration=duration,
            started_at_iso=started.isoformat(timespec="milliseconds"),
            deadline_iso=deadline.isoformat(timespec="milliseconds"),
            deadline_mono=time.monotonic() + duration,
        )

    async def _wait_old_cleared(
        self,
        old_cfg: InstanceConfig,
        old_seg: Segment,
        handover: Handover,
        stop_event: asyncio.Event,
    ) -> str:
        """返回 'confirmed' | 'deadline' | 'stopped'。"""
        deadline_mono = old_seg.deadline_mono + self.grace
        while True:
            if stop_event.is_set():
                return "stopped"
            handover.attempts += 1
            if await self._confirm_recovered(old_cfg):
                return "confirmed"
            if time.monotonic() >= deadline_mono:
                return "deadline"
            handover.set_stage(
                STAGE_CONFIRMING,
                f"正在确认 {old_cfg.instance_id} 已恢复（第 {handover.attempts} 次探测）；"
                f"若始终无法确认，将等到原故障截止后放行",
            )
            await asyncio.sleep(self.poll_interval)

    async def _run_handover(
        self,
        session: DrillSession,
        old_seg: Segment,
        to_instance_id: str,
        lose_receipt: bool,
        stop_event: asyncio.Event,
    ) -> None:
        old_cfg = self._cfg(old_seg.instance_id)
        new_cfg = self._cfg(to_instance_id)
        handover = session.handover or Handover(
            from_instance_id=old_seg.instance_id,
            to_instance_id=to_instance_id,
            lose_receipt=lose_receipt,
        )
        session.handover = handover
        new_seg: Optional[Segment] = None
        try:
            handover.set_stage(
                STAGE_RELEASE, f"向 {old_cfg.instance_id} 发送解除指令…"
            )
            receipt = await self._release(
                old_cfg, old_seg.token, lose_receipt=lose_receipt
            )
            handover.receipt_received = receipt.received
            if receipt.received:
                handover.set_stage(
                    STAGE_CONFIRM,
                    f"已收到 {old_cfg.instance_id} 的解除回执，确认其恢复…",
                )
                session.add_event(
                    "receipt_received",
                    f"收到 {old_cfg.instance_id} 解除回执",
                    old_cfg.instance_id,
                )
            else:
                handover.set_stage(
                    STAGE_RECEIPT_LOST,
                    f"未收到 {old_cfg.instance_id} 的解除回执"
                    f"（{'模拟回执丢失' if lose_receipt else '请求失败/超时'}），"
                    "改为轮询状态与 /metrics 探针确认恢复…",
                )
                session.add_event(
                    "receipt_lost",
                    f"{old_cfg.instance_id} 解除回执丢失：{receipt.detail}",
                    old_cfg.instance_id,
                )

            outcome = await self._wait_old_cleared(
                old_cfg, old_seg, handover, stop_event
            )
            if outcome == "stopped":
                return
            if outcome == "confirmed":
                handover.set_stage(
                    STAGE_RECOVERED,
                    f"已确认 {old_cfg.instance_id} 恢复：演练状态空闲且 /metrics 正常响应",
                )
                session.add_event(
                    "recovered_confirmed",
                    f"已确认原实例 {old_cfg.instance_id} 恢复",
                    old_cfg.instance_id,
                )
            else:
                handover.set_stage(
                    STAGE_DEADLINE,
                    f"未能即时确认恢复，已等到原故障截止时刻 {old_seg.deadline_iso}；"
                    f"{old_cfg.instance_id} 到期自行放行",
                )
                session.add_event(
                    "recovery_deadline",
                    f"未获恢复确认，等待原故障到期（{old_seg.deadline_iso}）后放行",
                    old_cfg.instance_id,
                )

            # 原目标已确保放行 -> 另一台接手，另起一段同样长的演练
            handover.set_stage(
                STAGE_ARM_NEXT,
                f"{new_cfg.instance_id} 自动接手，武装同样 {session.duration:g}s 的新段…",
            )
            session.segment_count += 1
            new_seg = self._build_segment(
                new_cfg.instance_id, session.duration, session.segment_count
            )
            session.current = new_seg
            arm = await self._arm(new_cfg, new_seg)
            if not arm.get("armed"):
                reason = arm.get("reason") or "rejected"
                session.phase = PHASE_FAILED
                handover.set_stage(
                    STAGE_ARM_FAILED,
                    f"新目标 {new_cfg.instance_id} 武装失败：{reason}",
                )
                session.add_event(
                    "arm_rejected",
                    f"接手武装被 {new_cfg.instance_id} 拒绝：{reason}",
                    new_cfg.instance_id,
                )
                return

            new_seg.armed = True
            # 武装后立即对账，保证状态页芯片立刻反映「仅新目标卡顿」
            await self._refresh_live()
            session.phase = PHASE_RUNNING
            handover.set_stage(
                STAGE_DONE,
                f"切换完成：当前目标 {new_cfg.instance_id}，"
                f"新段时长 {session.duration:g}s（与上一段相同）",
            )
            session.add_event(
                "handover_done",
                f"交接完成：{new_cfg.instance_id} 自动接手，"
                f"另起一段 {session.duration:g}s 演练",
                new_cfg.instance_id,
            )
        except asyncio.CancelledError:
            # 值班员解除：尽力放行所有已武装段，再把取消向上传递
            if new_seg is not None and new_seg.armed:
                with contextlib.suppress(Exception):
                    await self._release(
                        new_cfg, new_seg.token, False, timeout=1.5
                    )
            with contextlib.suppress(Exception):
                await self._release(old_cfg, old_seg.token, False, timeout=1.5)
            raise
        except Exception as exc:  # 交接异常不能静默杀死后台任务
            session.phase = PHASE_FAILED
            handover.set_stage(STAGE_ERROR, f"交接异常: {exc!r}")
            session.add_event("error", f"交接异常: {exc!r}")
