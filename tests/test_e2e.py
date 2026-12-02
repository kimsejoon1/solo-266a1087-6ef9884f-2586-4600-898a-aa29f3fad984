"""端到端自测。

启动两个真实 uvicorn 样例实例（v1/v2 两套分桶），核验页以 ASGI
进程内方式运行，覆盖：正常跨桶判定、换门槛离线试算、抓取超时、
抓取 500、实例重启/换桶、零新增流量。

运行（依赖见 web/requirements.txt）：
    python -m unittest tests.test_e2e -v
"""

import asyncio
import contextlib
import os
import socket
import subprocess
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as r:
                if r.status == 200:
                    return
        except OSError as exc:
            last = exc
        time.sleep(0.25)
    raise RuntimeError(f"实例 :{port} 未就绪: {last}")


class E2ETest(unittest.IsolatedAsyncioTestCase):
    proc_a = None
    proc_b = None
    port_a = None
    port_b = None
    base_a = None
    base_b = None
    client = None

    @classmethod
    def setUpClass(cls):
        cls.port_a = _free_port()
        cls.port_b = _free_port()
        cls.base_a = f"http://127.0.0.1:{cls.port_a}"
        cls.base_b = f"http://127.0.0.1:{cls.port_b}"
        # 演练链路计时调小，保证自测快速且确定性：
        # 实例丢回执响应延迟 3s > web 解除调用超时 1.2s -> 回执确实丢失
        os.environ["DRILL_RECEIPT_LOSS_DELAY_SECONDS"] = "3"
        os.environ["DRILL_RELEASE_TIMEOUT_SECONDS"] = "1.2"
        os.environ["DRILL_CONTROL_TIMEOUT_SECONDS"] = "3"
        os.environ["DRILL_CONFIRM_TIMEOUT_SECONDS"] = "1.5"
        os.environ["DRILL_POLL_INTERVAL_SECONDS"] = "0.1"
        os.environ["DRILL_RECOVERY_GRACE_SECONDS"] = "0.3"
        env_base = dict(os.environ)
        cls.proc_a = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app:app",
                "--host", "127.0.0.1", "--port", str(cls.port_a),
            ],
            cwd=os.path.join(ROOT, "sample_instance"),
            env={**env_base, "INSTANCE_ID": "instance-a", "BUCKET_LAYOUT": "v1"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        cls.proc_b = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app:app",
                "--host", "127.0.0.1", "--port", str(cls.port_b),
            ],
            cwd=os.path.join(ROOT, "sample_instance"),
            env={**env_base, "INSTANCE_ID": "instance-b", "BUCKET_LAYOUT": "v2"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        _wait_ready(cls.port_a)
        _wait_ready(cls.port_b)

        # 核验页指向这两个本地实例后再导入 app
        os.environ["INSTANCES"] = (
            f"instance-a:http://127.0.0.1:{cls.port_a},"
            f"instance-b:http://127.0.0.1:{cls.port_b}"
        )
        os.environ["SCRAPE_TIMEOUT_SECONDS"] = "1.5"

    @classmethod
    def tearDownClass(cls):
        for p in (cls.proc_a, cls.proc_b):
            if p and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
            if p and p.stdout is not None:
                p.stdout.close()

    async def asyncSetUp(self):
        import httpx
        from web.app import app, drill_manager

        self.transport = httpx.ASGITransport(app=app)
        self.client = httpx.AsyncClient(
            transport=self.transport, base_url="http://web"
        )
        self.drill_manager = drill_manager

    async def asyncTearDown(self):
        await self.client.aclose()

    async def _post(self, path, **body):
        r = await self.client.post(path, json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def _drill_status(self):
        r = await self.client.get("/api/drill/status")
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()

    async def _wait_drill_phase(self, phases, timeout=18.0):
        phases = set(phases)
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            last = await self._drill_status()
            if last["phase"] in phases:
                return last
            await asyncio.sleep(0.15)
        raise AssertionError(
            f"演练相位未到达 {phases}，最后状态: {last}"
        )

    async def _cleanup_drill(self):
        # 每个演练用例结束后取消后台对账任务，避免跨用例/事件循环残留
        with contextlib.suppress(Exception):
            await self._post("/api/drill/stop")
        await self.drill_manager.aclose()

    async def test_full_flow(self):
        # 1) 首轮抓取：只建立基线，无窗口可判
        r1 = await self._post("/api/scrape")
        self.assertTrue(r1["valid"], r1)

        # 2) 基线之后立刻再抓、且无流量 -> 证据不足（全站没有新增请求）
        r_idle = await self._post("/api/scrape")
        v_idle = await self._post(
            "/api/evaluate",
            round_id=r_idle["round_id"],
            threshold_ms=200,
            target_percent=95,
        )
        self.assertEqual(v_idle["status"], "inconclusive")
        self.assertIn("没有新增请求", v_idle["reason"])

        # 3) 制造跨桶流量：每实例 4 个 80ms + 4 个 300ms
        for iid in ("instance-a", "instance-b"):
            for delay in (80, 300):
                await self._post(
                    "/api/sample-request",
                    instance_id=iid,
                    count=4,
                    latency_ms=delay,
                )

        # 4) 再抓一轮，两实例均采齐
        r2 = await self._post("/api/scrape")
        self.assertTrue(r2["valid"], r2)
        self.assertEqual(
            [i["instance_id"] for i in r2["instances"]],
            ["instance-a", "instance-b"],
        )

        # 5) 门槛 100ms（同时是 v1 的桶边界 0.1，也是 v2 的桶边界 0.1）
        #    每实例 8 个请求中 4 个 <=100ms，全站精确比例 50%
        v50 = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        self.assertEqual(v50["status"], "go", v50["reason"])
        self.assertEqual(v50["total_new"], 16)
        self.assertAlmostEqual(v50["lower_ratio"], 0.5, places=6)
        self.assertAlmostEqual(v50["upper_ratio"], 0.5, places=6)
        self.assertEqual(sum(p["delta_total"] for p in v50["per_instance"]), 16)

        # 6) 门槛落在桶间隙 300ms：v1 边界 0.25/0.5，v2 边界 0.2/0.4
        #    每实例：必然达标 4（80ms），可能达标 8（含 300ms）
        #    全站区间 [50%, 100%]；目标 75% 落在区间内 -> 证据不足（跨桶判定）
        v_cross = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=300,
            target_percent=75,
        )
        self.assertEqual(v_cross["status"], "inconclusive", v_cross["reason"])
        self.assertAlmostEqual(v_cross["lower_ratio"], 0.5, places=6)
        self.assertAlmostEqual(v_cross["upper_ratio"], 1.0, places=6)
        # 同一目标下，把门槛放宽到 500ms（两边界之上）-> 精确 100% -> 可放量
        v_loose = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=500,
            target_percent=75,
        )
        self.assertEqual(v_loose["status"], "go", v_loose["reason"])
        # 门槛收紧到 10ms：上界 0 < 目标 -> 暂停
        v_tight = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=10,
            target_percent=50,
        )
        self.assertEqual(v_tight["status"], "pause", v_tight["reason"])

        # 7) 换门槛试算不产生新抓取：轮次数保持不变
        rounds_before = (await self.client.get("/api/rounds")).json()
        n_before = len(rounds_before["rounds"])
        for t in (20, 60, 150, 250, 900):
            await self._post(
                "/api/evaluate",
                round_id=r2["round_id"],
                threshold_ms=t,
                target_percent=80,
            )
        rounds_after = (await self.client.get("/api/rounds")).json()
        self.assertEqual(len(rounds_after["rounds"]), n_before)

        # 8) 模拟抓取超时：下一轮整轮证据不足，且不影响对历史采齐轮次复算
        await self._post(
            "/api/control/timeout",
            instance_id="instance-a",
            mode="timeout",
            count=1,
        )
        r_to = await self._post("/api/scrape")
        self.assertFalse(r_to["valid"])
        self.assertIn("超时", r_to["invalid_reason"])
        v_old = await self._post(
            "/api/evaluate",
            round_id=r2["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        self.assertEqual(v_old["status"], "go")  # 历史轮次仍可试算

        # 故障消耗后自动恢复：下一轮重新采齐（基线已跨过失败窗口推进）
        r_ok = await self._post("/api/scrape")
        self.assertTrue(r_ok, r_ok)

        # 9) 模拟抓取 500
        await self._post(
            "/api/control/timeout",
            instance_id="instance-b",
            mode="error500",
            count=1,
        )
        r_500 = await self._post("/api/scrape")
        self.assertFalse(r_500["valid"])
        self.assertIn("500", r_500["invalid_reason"])

        # 10) 实例重启 + 换分桶布局：检测为重启，证据不足
        await self._post(
            "/api/control/restart",
            instance_id="instance-b",
            bucket_layout="v1",
        )
        r_restart = await self._post("/api/scrape")
        self.assertFalse(r_restart["valid"])
        self.assertIn("重启", r_restart["invalid_reason"])

        # 11) 重启后新一轮只建立基线；再来流量+抓取后恢复正常判定
        r_base = await self._post("/api/scrape")
        self.assertTrue(r_base["valid"], r_base)
        await self._post(
            "/api/sample-request",
            instance_id="instance-b",
            count=2,
            latency_ms=80,
        )
        r_recover = await self._post("/api/scrape")
        self.assertTrue(r_recover["valid"], r_recover)
        v_recover = await self._post(
            "/api/evaluate",
            round_id=r_recover["round_id"],
            threshold_ms=100,
            target_percent=50,
        )
        # B 新增 2 个全达标；A 无新增 -> 全站比例仍由 B 决定
        self.assertEqual(v_recover["total_new"], 2)
        self.assertEqual(v_recover["status"], "go", v_recover["reason"])

    # ---------------- 限时抓取超时演练（真实三进程链路） ----------------
    async def test_drill_expiry_releases_waiters_while_work_keeps_responding(self):
        import httpx

        try:
            # 页面静态资源包含演练面板
            page = await self.client.get("/")
            self.assertEqual(page.status_code, 200)
            self.assertIn("btn-drill-start", page.text)
            js = await self.client.get("/static/app.js")
            self.assertEqual(js.status_code, 200)
            self.assertIn("/api/drill/transfer", js.text)

            # 1) 在 instance-a 启动 4s 限时演练
            start = await self._post(
                "/api/drill/start", instance_id="instance-a", duration_seconds=4
            )
            self.assertEqual(start["phase"], "running")
            self.assertEqual(start["current"]["instance_id"], "instance-a")
            token_a = start["current"]["token"]

            async with httpx.AsyncClient(timeout=12.0) as raw:
                # 一个长超时 /metrics 抓取在卡顿期间挂起，等待放行
                metrics_waiter = asyncio.create_task(
                    raw.get(f"{self.base_a}/metrics")
                )
                await asyncio.sleep(0.5)
                self.assertEqual(
                    (await raw.get(f"{self.base_a}/control/drill/state")).json()[
                        "in_flight_metrics"
                    ],
                    1,
                )

                # 2) 同一台被卡的实例上 /work 必须照常快速响应
                t0 = time.time()
                work = await raw.post(
                    f"{self.base_a}/work", params={"delay_ms": 10}
                )
                self.assertEqual(work.status_code, 200)
                self.assertLess(time.time() - t0, 3.0)

                # 3) 经核验页抓取一轮：A 超时、整轮证据不足，B 正常
                r_bad = await self._post("/api/scrape")
                self.assertFalse(r_bad["valid"])
                self.assertIn("instance-a", r_bad["invalid_reason"])
                self.assertIn("超时", r_bad["invalid_reason"])

                # 4) 不做解除，等段到期 -> 会话 completed，A 自行恢复
                done = await self._wait_drill_phase(("completed",), timeout=15)
                self.assertEqual(done["current"]["instance_id"], "instance-a")
                self.assertTrue(
                    any(e["kind"] == "expired" for e in done["events"])
                )

                # 5) 到期事件放行仍在等待的长抓取，拿到完整指标 200
                resp = await asyncio.wait_for(metrics_waiter, timeout=8)
                self.assertEqual(resp.status_code, 200)
                self.assertIn("http_request_duration_seconds", resp.text)

                state_a = (
                    await raw.get(f"{self.base_a}/control/drill/state")
                ).json()
                self.assertFalse(state_a["active"])
                self.assertEqual(state_a["token"], None)

            # 6) 恢复后再抓一轮，两实例重新采齐
            r_ok = await self._post("/api/scrape")
            self.assertTrue(r_ok["valid"], r_ok)
            self.assertEqual(
                [i["instance_id"] for i in r_ok["instances"]],
                ["instance-a", "instance-b"],
            )
        finally:
            await self._cleanup_drill()

    async def test_drill_transfer_with_lost_receipt_hands_over_same_duration(self):
        import httpx

        try:
            # 1) A 启动 5s 段
            start = await self._post(
                "/api/drill/start", instance_id="instance-a", duration_seconds=5
            )
            self.assertEqual(start["phase"], "running")
            token_a = start["current"]["token"]

            # 2) 勾选「模拟解除回执丢失」并转移（不指定目标 -> 另一台 B）
            tr = await self.client.post(
                "/api/drill/transfer", json={"lose_receipt": True}
            )
            self.assertEqual(tr.status_code, 200, tr.text)
            tr_body = tr.json()
            self.assertEqual(tr_body["phase"], "handing_over")
            self.assertEqual(tr_body["handover"]["from_instance_id"], "instance-a")
            self.assertEqual(tr_body["handover"]["to_instance_id"], "instance-b")
            self.assertTrue(tr_body["handover"]["lose_receipt"])

            # 3) 轮询页面同款状态：观察交接阶段，直到 B 以相同时长接手
            stages = []
            final = None
            deadline = time.time() + 20
            while time.time() < deadline:
                s = await self._drill_status()
                h = s.get("handover")
                if h:
                    stages.append(h["stage"])
                if (
                    s["phase"] == "running"
                    and s["current"]
                    and s["current"]["instance_id"] == "instance-b"
                ):
                    final = s
                    break
                await asyncio.sleep(0.1)
            self.assertIsNotNone(
                final, f"B 未接手；观察到的阶段序列: {stages}"
            )
            self.assertEqual(final["current"]["duration_seconds"], 5)
            self.assertNotEqual(final["current"]["token"], token_a)
            self.assertEqual(final["handover"]["stage"], "done")
            self.assertFalse(final["handover"]["receipt_received"])
            self.assertTrue(
                any(e["kind"] == "receipt_lost" for e in final["events"]),
                final["events"],
            )
            self.assertTrue(
                any(e["kind"] == "recovered_confirmed" for e in final["events"])
            )
            self.assertTrue(
                any(e["kind"] == "handover_done" for e in final["events"])
            )

            async with httpx.AsyncClient(timeout=6.0) as raw:
                # 4) 此时只有 B 的 /metrics 被卡，A 已恢复
                state_a = (
                    await raw.get(f"{self.base_a}/control/drill/state")
                ).json()
                state_b = (
                    await raw.get(f"{self.base_b}/control/drill/state")
                ).json()
                self.assertFalse(state_a["active"], state_a)
                self.assertTrue(state_b["active"], state_b)
                self.assertEqual(state_b["token"], final["current"]["token"])

                # 5) B 上挂一个长抓取；网页点「解除演练」-> 立即放行
                metrics_waiter = asyncio.create_task(
                    raw.get(f"{self.base_b}/metrics")
                )
                await asyncio.sleep(0.4)
                t0 = time.time()
                stopped = await self._post("/api/drill/stop")
                self.assertEqual(stopped["phase"], "stopped")
                resp = await asyncio.wait_for(metrics_waiter, timeout=6)
                self.assertEqual(resp.status_code, 200)
                self.assertLess(time.time() - t0, 3.0)  # 解除即时放行

                state_b2 = (
                    await raw.get(f"{self.base_b}/control/drill/state")
                ).json()
                self.assertFalse(state_b2["active"])

            status = await self._drill_status()
            self.assertEqual(status["phase"], "stopped")
            # 停止后再转移/启动的按钮语义
            self.assertTrue(status["actions"]["start"])
            self.assertFalse(status["actions"]["transfer"])
        finally:
            await self._cleanup_drill()

    async def test_drill_stale_arm_command_after_expiry_is_discarded(self):
        import httpx

        # 直接向实例发送一条送达时已过 expires_at 的开启指令
        past = (datetime.now(timezone.utc) - timedelta(seconds=2)).isoformat()
        async with httpx.AsyncClient(timeout=5.0) as raw:
            r = await raw.post(
                f"{self.base_a}/control/drill/arm",
                params={
                    "token": "stale-command-1",
                    "duration_seconds": 5,
                    "expires_at": past,
                },
            )
            self.assertEqual(r.status_code, 200)
            body = r.json()
            self.assertFalse(body["armed"])
            self.assertEqual(body["reason"], "expired_delivery")
            state = (await raw.get(f"{self.base_a}/control/drill/state")).json()
            self.assertFalse(state["active"])
            self.assertNotEqual(state["token"], "stale-command-1")

        # 经网页启动时若实例返回丢弃，状态机呈现 discarded 且不占场
        try:
            # 用一个必然已过期的指令无法经网页构造（网页即时发送），
            # 这里验证正常启动-解除链路不受影响、且一次只跑一场
            s = await self._post(
                "/api/drill/start", instance_id="instance-b", duration_seconds=2
            )
            self.assertEqual(s["phase"], "running")
            conflict = await self.client.post(
                "/api/drill/start",
                json={"instance_id": "instance-a", "duration_seconds": 2},
            )
            self.assertEqual(conflict.status_code, 409)
            await self._post("/api/drill/stop")
        finally:
            await self._cleanup_drill()

    async def test_sampler_start_stop(self):
        s = await self._post("/api/sampler/start", interval_seconds=1)
        self.assertTrue(s["running"])
        await asyncio.sleep(2.2)
        s = (await self.client.get("/api/sampler")).json()
        self.assertTrue(s["running"])
        rounds = (await self.client.get("/api/rounds")).json()
        self.assertGreaterEqual(len(rounds["rounds"]), 1)
        s = await self._post("/api/sampler/stop")
        self.assertFalse(s["running"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
