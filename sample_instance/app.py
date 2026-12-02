"""带延迟 Histogram 的样例 HTTP 实例。

设计要点
========
* 用 prometheus_client 的 Histogram 记录请求延迟，但为了能模拟
  「滚动发布后新旧实例分桶不同」，不使用全局默认注册表，而是把
  CollectorRegistry 挂在 app.state 上——重启时直接丢弃旧注册表、
  用新的 BUCKETS 布局重建，累计计数同时清零，真实模拟进程重启。
* /control/fault 可让接下来 N 次 /metrics 抓取超时（慢速响应）
  或返回 500，模拟抓取失败；故障次数消耗完自动恢复。
* /work 接收 delay_ms，可人为制造落在任意桶区间的延迟；不传则
  按指数分布随机，便于产生跨桶流量。
"""

from __future__ import annotations

import asyncio
import os
import random
import time
from datetime import datetime, timezone

from fastapi import FastAPI, Query, Request
from prometheus_client import CONTENT_TYPE_LATEST, Histogram, generate_latest

METRIC_NAME = os.getenv("METRIC_NAME", "http_request_duration_seconds")
INSTANCE_ID = os.getenv("INSTANCE_ID", "instance")

# 模拟「解除回执丢失」时，解除已生效但响应延迟的秒数：
# 取大于 web 侧解除调用超时的值，调用方只会看到超时（回执丢失）。
DRILL_RECEIPT_LOSS_DELAY = float(
    os.getenv("DRILL_RECEIPT_LOSS_DELAY_SECONDS", "10")
)

# 两套分桶布局，模拟滚动发布中旧版本(v1)与新版本(v2)的桶定义差异
LAYOUTS = {
    "v1": [0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5],
    "v2": [0.02, 0.05, 0.1, 0.2, 0.4, 0.8, 1.5, 3.0],
}


def _parse_buckets(raw: str) -> list[float]:
    return [float(x.strip()) for x in raw.split(",") if x.strip()]


DEFAULT_LAYOUT = os.getenv("BUCKET_LAYOUT", "v1")
if DEFAULT_LAYOUT not in LAYOUTS:
    # 也允许直接传桶边界列表
    LAYOUTS[DEFAULT_LAYOUT] = _parse_buckets(DEFAULT_LAYOUT)


def _parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


class DrillController:
    """限时抓取超时演练的执行端（每实例一个，进程内单例）。

    语义
    ====
    * ``arm(token, duration, expires_at)`` 武装一段持续 ``duration`` 秒的
      /metrics 卡顿：之后到达的 /metrics 请求在 ``release_event`` 上等待，
      不占用 InstanceState.lock，因此 /work 与控制端点照常响应。
    * 段到期由后台看门狗自动 ``end(reason="expiry")``；解除端点立即
      ``end(reason="cancel")``。两种结束都会 ``set`` 事件，**所有仍在等待
      的抓取 handler 立即放行**并返回最新指标。
    * 指令携带绝对 ``expires_at``：开启指令送达时若已到期，直接丢弃、
      不武装（模拟迟到/重放的开启指令）。
    * ``token`` 做代际栅栏：旧段的解除/迟到回执不会误放新段。
    """

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.token: str | None = None
        self.duration: float | None = None
        self.armed_at_iso: str | None = None
        self.expires_at_iso: str | None = None
        self.deadline_mono: float | None = None
        self._event: asyncio.Event | None = None
        self._watchdog: asyncio.Task | None = None
        self.in_flight = 0
        self.released_total = 0
        self.arm_count = 0
        self.last_action: str | None = None

    def snapshot(self) -> dict:
        remaining = None
        if self.token is not None and self.deadline_mono is not None:
            remaining = max(0.0, self.deadline_mono - time.monotonic())
        return {
            "active": self.token is not None,
            "token": self.token,
            "duration_seconds": self.duration,
            "armed_at": self.armed_at_iso,
            "expires_at": self.expires_at_iso,
            "remaining_seconds": round(remaining, 2) if remaining is not None else None,
            "in_flight_metrics": self.in_flight,
            "released_total": self.released_total,
            "arm_count": self.arm_count,
            "last_action": self.last_action,
        }

    async def arm(
        self, token: str, duration: float, expires_at: str | None
    ) -> dict:
        async with self.lock:
            if self.token is not None:
                return {
                    "armed": False,
                    "reason": "already_active",
                    "active_token": self.token,
                    "state": self.snapshot(),
                }
            if expires_at is not None:
                try:
                    expiry = _parse_iso(expires_at)
                except ValueError:
                    return {"armed": False, "reason": "bad_expires_at"}
                # 开启指令送达时若已到期 -> 直接丢弃，不武装
                if datetime.now(timezone.utc) >= expiry:
                    self.last_action = "arm_discarded_expired"
                    return {
                        "armed": False,
                        "reason": "expired_delivery",
                        "discarded": True,
                        "expires_at": expires_at,
                    }

            event = asyncio.Event()
            self.token = token
            self.duration = duration
            self.armed_at_iso = datetime.now(timezone.utc).isoformat(
                timespec="milliseconds"
            )
            self.expires_at_iso = expires_at
            self.deadline_mono = time.monotonic() + duration
            self._event = event
            self._watchdog = asyncio.create_task(self._expire_watchdog(token, duration))
            self.arm_count += 1
            self.last_action = "armed"
            return {
                "armed": True,
                "token": token,
                "duration_seconds": duration,
                "armed_at": self.armed_at_iso,
                "expires_at": expires_at,
                "remaining_seconds": duration,
            }

    async def _expire_watchdog(self, token: str, duration: float) -> None:
        try:
            await asyncio.sleep(duration)
        except asyncio.CancelledError:
            return
        await self.end(token=token, reason="expiry")

    async def end(self, token: str | None = None, reason: str = "cancel") -> dict:
        """结束当前段并放行所有等待中的 /metrics。token 不匹配则拒绝。"""
        async with self.lock:
            if self.token is None:
                return {"ended": False, "reason": "inactive"}
            if token is not None and token != self.token:
                return {
                    "ended": False,
                    "reason": "token_mismatch",
                    "active_token": self.token,
                }
            event = self._event
            watchdog = self._watchdog
            self.token = None
            self._event = None
            self._watchdog = None
            self.deadline_mono = None
            self.last_action = f"released_{reason}"
            self.released_total += 1
        # 锁外取消看门狗、set 事件：等待中的 handler 立即被唤醒放行
        if watchdog is not None:
            watchdog.cancel()
        if event is not None:
            event.set()
        return {"ended": True, "reason": reason}

    async def wait_for_release(self, request: Request) -> None:
        """供 /metrics 调用：演练活跃时在此等待，直到解除/到期或客户端断开。"""
        event = self._event
        if event is None:
            return
        self.in_flight += 1
        try:
            while not event.is_set():
                try:
                    await asyncio.wait_for(event.wait(), timeout=0.2)
                except asyncio.TimeoutError:
                    pass
                # 抓取方超时断开后不必再等；客户端断开即结束本请求
                if await request.is_disconnected():
                    break
        finally:
            self.in_flight -= 1


class InstanceState:
    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.registry = None
        self.histogram = None
        self.layout = DEFAULT_LAYOUT
        self.restarts = 0
        self.pending_timeouts = 0
        self.pending_errors = 0
        self.metrics_in_flight = 0
        self.drill = DrillController()
        self._build_registry()

    def _build_registry(self) -> None:
        from prometheus_client import CollectorRegistry

        self.registry = CollectorRegistry()
        self.histogram = Histogram(
            METRIC_NAME,
            "HTTP request latency in seconds",
            labelnames=("instance",),
            buckets=LAYOUTS[self.layout],
            registry=self.registry,
        )

    def snapshot(self) -> dict:
        return {
            "instance_id": INSTANCE_ID,
            "layout": self.layout,
            "restarts": self.restarts,
            "pending_timeouts": self.pending_timeouts,
            "pending_errors": self.pending_errors,
            "drill": self.drill.snapshot(),
        }


app = FastAPI(title=f"sample-instance-{INSTANCE_ID}")
app.state.instance = InstanceState()
state: InstanceState = app.state.instance


@app.get("/health")
def health():
    return {"status": "ok", "instance": INSTANCE_ID}


@app.post("/work")
async def work(delay_ms: float | None = Query(default=None, ge=0, le=60000)):
    if delay_ms is None:
        # 指数分布，均值约 80ms，少量长尾自然跨越多个桶
        delay = random.expovariate(1.0 / 0.08)
        delay = min(delay, 4.0)
    else:
        delay = delay_ms / 1000.0

    with state.histogram.labels(instance=INSTANCE_ID).time():
        await asyncio.sleep(delay)
    return {"slept_seconds": delay, "instance": INSTANCE_ID}


@app.get("/metrics")
async def metrics(request: Request):
    from fastapi.responses import PlainTextResponse, Response

    async with state.lock:
        if state.pending_errors > 0:
            state.pending_errors -= 1
            return PlainTextResponse("simulated scrape failure", status_code=500)
        if state.pending_timeouts > 0:
            # 故障立即记账：抓取方会先超时断开。轮询连接状态，
            # 客户端一断开就结束，不占用锁阻塞下一轮抓取；
            # 若抓取方超时设置很长，则最多挂 30s 自动释放。
            state.pending_timeouts -= 1
            state.metrics_in_flight += 1
            deadline = asyncio.get_event_loop().time() + 30.0
            try:
                while asyncio.get_event_loop().time() < deadline:
                    if await request.is_disconnected():
                        break
                    await asyncio.sleep(0.1)
            finally:
                state.metrics_in_flight -= 1
            if await request.is_disconnected():
                # 客户端已断开，响应体已无意义，直接结束请求
                return Response(status_code=200)

    # 限时演练卡顿：在 state.lock 之外等待解除事件，事件一到（解除或
    # 到期）立即放行；等待期间 /work 与 /control/* 不受影响。
    await state.drill.wait_for_release(request)

    data = generate_latest(state.registry)
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)


@app.post("/control/restart")
async def restart(layout: str | None = Query(default=None)):
    """模拟进程重启：丢弃注册表 -> 计数器清零，可同时换分桶布局。"""
    async with state.lock:
        if layout is not None:
            if layout not in LAYOUTS:
                from fastapi import HTTPException

                raise HTTPException(400, f"未知布局 {layout}，可选 {list(LAYOUTS)}")
            state.layout = layout
        state._build_registry()
        state.restarts += 1
        state.pending_timeouts = 0
        state.pending_errors = 0
    # 重启语义下演练执行端状态也一并清空（放行可能在等的抓取）
    await state.drill.end(reason="restart")
    return state.snapshot()


@app.post("/control/fault")
async def inject_fault(
    mode: str = Query("timeout", pattern="^(timeout|error500)$"),
    count: int = Query(1, ge=1, le=10),
):
    async with state.lock:
        if mode == "timeout":
            state.pending_timeouts += count
        else:
            state.pending_errors += count
    return state.snapshot()


# ---------------- 限时抓取超时演练（执行端） ----------------
@app.post("/control/drill/arm")
async def drill_arm(
    token: str = Query(..., min_length=1, max_length=64),
    duration_seconds: float = Query(..., gt=0, le=3600),
    expires_at: str | None = Query(default=None),
):
    """武装一段限时 /metrics 卡顿。

    ``expires_at`` 为开启指令的绝对送达截止（UTC ISO）；若送达时已到期，
    直接丢弃并返回 ``armed=false, reason=expired_delivery``。
    """
    return await state.drill.arm(token, duration_seconds, expires_at)


@app.post("/control/drill/release")
async def drill_release(
    token: str | None = Query(default=None, max_length=64),
    lose_receipt: bool = Query(default=False),
):
    """解除演练、放行等待中的抓取。

    ``lose_receipt=true`` 时解除照常生效，但响应延迟超过调用方超时，
    用于模拟「解除回执丢失」。
    """
    result = await state.drill.end(token=token, reason="cancel")
    if lose_receipt:
        # 解除已经生效；这里把回执拖到调用方超时之后，模拟回执丢失。
        await asyncio.sleep(DRILL_RECEIPT_LOSS_DELAY)
    return {"ok": True, "release": result, "state": state.drill.snapshot()}


@app.get("/control/drill/state")
def drill_state():
    return state.drill.snapshot()


@app.get("/control/state")
def control_state():
    return state.snapshot()
