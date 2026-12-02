"""限时抓取超时演练的单元测试。

两部分：
* ``DrillManager`` 交接状态机：用假协议调用验证「一次一场」、
  转移互斥、回执丢失后确认恢复、确认失败时等到原故障到期、
  新段相同时长、解除中止交接等语义（不依赖真实进程/网络）；
* 样例实例 ``DrillController``：过期开启指令丢弃、到期/解除放行
  等待中的抓取、token 代际栅栏。

真实三进程链路（含网页 API 与丢回执切换）见 tests/test_e2e.py。
"""

import asyncio
import importlib.util
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from web.drill import (  # noqa: E402
    PHASE_DISCARDED,
    PHASE_HANDING_OVER,
    PHASE_RUNNING,
    DrillError,
    DrillManager,
    _ReleaseReceipt,
)
from web.scraper import InstanceConfig  # noqa: E402


async def _noop(*args, **kwargs):
    return None


async def _arm_ok(cfg, seg):
    return {"armed": True}


async def _release_ok(cfg, token, lose_receipt=False, timeout=None):
    return _ReleaseReceipt(True, "ok")


def _configs():
    return [
        InstanceConfig("instance-a", "http://127.0.0.1:8001", "m"),
        InstanceConfig("instance-b", "http://127.0.0.1:8002", "m"),
    ]


class DrillManagerStateMachineTest(unittest.IsolatedAsyncioTestCase):
    def _manager(self, **kw):
        opts = dict(
            control_timeout=1.0,
            release_timeout=1.0,
            confirm_timeout=0.2,
            poll_interval=0.02,
            grace=0.05,
        )
        opts.update(kw)
        return DrillManager(_configs(), **opts)

    async def asyncTearDown(self):
        # 确保每个用例的后台对账任务都在本用例事件循环内取消
        mgr = getattr(self, "mgr", None)
        if mgr is not None:
            await mgr.aclose()

    async def test_idle_status(self):
        self.mgr = self._manager()
        s = self.mgr.status_dict()
        self.assertEqual(s["phase"], "idle")
        self.assertTrue(s["actions"]["start"])
        self.assertFalse(s["actions"]["transfer"])
        self.assertFalse(s["actions"]["stop"])
        self.assertEqual([i["instance_id"] for i in s["instances"]],
                         ["instance-a", "instance-b"])

    async def test_start_arms_selected_instance_with_duration(self):
        self.mgr = self._manager()
        calls = []

        async def fake_arm(cfg, seg):
            calls.append((cfg.instance_id, seg.duration, seg.token))
            return {"armed": True}

        self.mgr._arm = fake_arm
        self.mgr._refresh_live = _noop
        s = await self.mgr.start("instance-a", 3)
        self.assertEqual(s["phase"], PHASE_RUNNING)
        self.assertEqual(s["current"]["instance_id"], "instance-a")
        self.assertEqual(s["current"]["duration_seconds"], 3)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "instance-a")
        self.assertTrue(calls[0][2].startswith("seg-"))

    async def test_second_start_conflicts_while_running(self):
        self.mgr = self._manager()
        self.mgr._arm = _arm_ok
        self.mgr._refresh_live = _noop
        await self.mgr.start("instance-a", 5)
        with self.assertRaises(DrillError) as cm:
            await self.mgr.start("instance-b", 5)
        self.assertEqual(cm.exception.status_code, 409)

    async def test_stale_arm_is_discarded(self):
        self.mgr = self._manager()

        async def fake_arm(cfg, seg):
            return {"armed": False, "reason": "expired_delivery",
                    "discarded": True}

        self.mgr._arm = fake_arm
        self.mgr._refresh_live = _noop
        s = await self.mgr.start("instance-a", 2)
        self.assertEqual(s["phase"], PHASE_DISCARDED)
        self.assertTrue(any(e["kind"] == "arm_discarded" for e in s["events"]))
        # 丢弃后允许重新启动一场
        self.assertTrue(s["actions"]["start"])

    async def test_transfer_requires_running_session(self):
        self.mgr = self._manager()
        with self.assertRaises(DrillError) as cm:
            await self.mgr.transfer()
        self.assertEqual(cm.exception.status_code, 409)

    async def test_transfer_to_same_instance_rejected(self):
        self.mgr = self._manager()
        self.mgr._arm = _arm_ok
        self.mgr._refresh_live = _noop
        await self.mgr.start("instance-a", 4)
        with self.assertRaises(DrillError) as cm:
            await self.mgr.transfer("instance-a")
        self.assertEqual(cm.exception.status_code, 400)

    async def test_transfer_confirmed_takes_over_same_duration(self):
        self.mgr = self._manager()
        arms, releases = [], []

        async def fake_arm(cfg, seg):
            arms.append((cfg.instance_id, seg.duration))
            return {"armed": True}

        async def fake_release(cfg, token, lose_receipt=False, timeout=None):
            releases.append((cfg.instance_id, token, lose_receipt))
            return _ReleaseReceipt(True, "ok")

        async def fake_confirm(cfg):
            return True

        self.mgr._arm = fake_arm
        self.mgr._release = fake_release
        self.mgr._confirm_recovered = fake_confirm
        self.mgr._refresh_live = _noop

        await self.mgr.start("instance-a", 4)
        kicked = await self.mgr.transfer(None, False)
        self.assertEqual(kicked["phase"], PHASE_HANDING_OVER)
        self.assertEqual(kicked["handover"]["from_instance_id"], "instance-a")
        self.assertEqual(kicked["handover"]["to_instance_id"], "instance-b")

        await asyncio.wait_for(self.mgr._handover_task, timeout=5)
        s = self.mgr.status_dict()
        self.assertEqual(s["phase"], PHASE_RUNNING)
        self.assertEqual(s["current"]["instance_id"], "instance-b")
        self.assertEqual(s["current"]["duration_seconds"], 4)  # 同样长
        self.assertEqual(arms, [("instance-a", 4), ("instance-b", 4)])
        self.assertEqual(releases[0][0], "instance-a")
        self.assertFalse(releases[0][2])
        self.assertEqual(s["handover"]["stage"], "done")
        self.assertTrue(
            any(e["kind"] == "recovered_confirmed" for e in s["events"])
        )
        self.assertTrue(
            any(e["kind"] == "handover_done" for e in s["events"])
        )

    async def test_receipt_loss_then_confirmation_succeeds(self):
        self.mgr = self._manager()
        releases = []

        async def fake_arm(cfg, seg):
            return {"armed": True}

        async def fake_release(cfg, token, lose_receipt=False, timeout=None):
            releases.append(lose_receipt)
            return _ReleaseReceipt(False, "等待解除回执超时")

        async def fake_confirm(cfg):
            return True

        self.mgr._arm = fake_arm
        self.mgr._release = fake_release
        self.mgr._confirm_recovered = fake_confirm
        self.mgr._refresh_live = _noop

        await self.mgr.start("instance-a", 3)
        await self.mgr.transfer(None, True)
        await asyncio.wait_for(self.mgr._handover_task, timeout=5)
        s = self.mgr.status_dict()
        self.assertEqual(s["phase"], PHASE_RUNNING)
        self.assertEqual(s["current"]["instance_id"], "instance-b")
        self.assertTrue(releases[0])  # 首次解除带了丢回执模拟标记
        self.assertTrue(
            any(e["kind"] == "receipt_lost" for e in s["events"])
        )
        self.assertEqual(s["handover"]["receipt_received"], False)

    async def test_handover_falls_back_to_old_deadline(self):
        self.mgr = self._manager(poll_interval=0.02, grace=0.05)
        arms = []

        async def fake_arm(cfg, seg):
            arms.append((cfg.instance_id, seg.duration))
            return {"armed": True}

        async def fake_release(cfg, token, lose_receipt=False, timeout=None):
            return _ReleaseReceipt(True, "ok")

        async def fake_confirm(cfg):
            return False  # 恢复确认始终不可用

        self.mgr._arm = fake_arm
        self.mgr._release = _release_ok
        self.mgr._confirm_recovered = fake_confirm
        self.mgr._refresh_live = _noop

        duration = 1.2
        await self.mgr.start("instance-a", duration)
        t0 = asyncio.get_event_loop().time()
        await self.mgr.transfer(None, False)
        await asyncio.wait_for(self.mgr._handover_task, timeout=5)
        elapsed = asyncio.get_event_loop().time() - t0
        s = self.mgr.status_dict()
        self.assertEqual(s["current"]["instance_id"], "instance-b")
        self.assertEqual(arms[-1], ("instance-b", duration))
        self.assertGreaterEqual(elapsed, duration - 0.2)  # 确实等了原段到期
        self.assertTrue(
            any(e["kind"] == "recovery_deadline" for e in s["events"])
        )

    async def test_stop_during_handover_aborts_and_releases(self):
        self.mgr = self._manager()
        releases = []
        block = asyncio.Event()

        async def fake_arm(cfg, seg):
            return {"armed": True}

        async def fake_release(cfg, token, lose_receipt=False, timeout=None):
            releases.append((cfg.instance_id, token))
            return _ReleaseReceipt(True, "ok")

        async def fake_confirm(cfg):
            await block.wait()  # 模拟确认探针一直卡住
            return True

        self.mgr._arm = fake_arm
        self.mgr._release = fake_release
        self.mgr._confirm_recovered = fake_confirm
        self.mgr._refresh_live = _noop

        await self.mgr.start("instance-a", 30)
        await self.mgr.transfer(None, True)
        await asyncio.sleep(0.1)
        self.assertEqual(self.mgr.status_dict()["phase"], PHASE_HANDING_OVER)
        handover_task = self.mgr._handover_task

        s = await self.mgr.stop()
        self.assertEqual(s["phase"], "stopped")
        self.assertTrue(handover_task.done())
        self.assertTrue(any(iid == "instance-a" for iid, _ in releases))
        block.set()  # 释放可能残留的等待协程（任务已取消，仅为整洁）


class DrillControllerTest(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location(
            "sample_instance_under_test",
            os.path.join(ROOT, "sample_instance", "app.py"),
        )
        cls.sample_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.sample_mod)

    async def test_stale_arm_at_delivery_is_discarded(self):
        d = self.sample_mod.DrillController()
        past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
        r = await d.arm("tok-stale", 2.0, past)
        self.assertFalse(r["armed"])
        self.assertEqual(r["reason"], "expired_delivery")
        self.assertFalse(d.snapshot()["active"])

        bad = await d.arm("tok-bad", 2.0, "not-a-date")
        self.assertFalse(bad["armed"])
        self.assertEqual(bad["reason"], "bad_expires_at")

    async def test_cancel_releases_waiting_scrapes_and_fences_tokens(self):
        d = self.sample_mod.DrillController()

        class FakeRequest:
            async def is_disconnected(self):
                return False

        r = await d.arm("seg-1", 10.0, None)
        self.assertTrue(r["armed"])
        waiter = asyncio.create_task(d.wait_for_release(FakeRequest()))
        await asyncio.sleep(0.1)
        self.assertEqual(d.snapshot()["in_flight_metrics"], 1)

        # 旧/错误 token 的解除不得放行当前段
        wrong = await d.end(token="seg-other", reason="cancel")
        self.assertFalse(wrong["ended"])
        self.assertEqual(wrong["reason"], "token_mismatch")
        self.assertFalse(waiter.done())

        # 正确 token 解除 -> 等待中的抓取立即放行
        ok = await d.end(token="seg-1", reason="cancel")
        self.assertTrue(ok["ended"])
        await asyncio.wait_for(waiter, timeout=2)
        snap = d.snapshot()
        self.assertFalse(snap["active"])
        self.assertEqual(snap["in_flight_metrics"], 0)

        # 重复解除幂等
        again = await d.end(token="seg-1", reason="cancel")
        self.assertFalse(again["ended"])

    async def test_expiry_watchdog_releases_waiters(self):
        d = self.sample_mod.DrillController()

        class FakeRequest:
            async def is_disconnected(self):
                return False

        await d.arm("seg-exp", 0.35, None)
        waiter = asyncio.create_task(d.wait_for_release(FakeRequest()))
        await asyncio.wait_for(waiter, timeout=3)
        self.assertFalse(d.snapshot()["active"])
        self.assertEqual(d.snapshot()["last_action"], "released_expiry")

    async def test_second_arm_while_active_rejected(self):
        d = self.sample_mod.DrillController()
        await d.arm("seg-1", 5.0, None)
        r = await d.arm("seg-2", 5.0, None)
        self.assertFalse(r["armed"])
        self.assertEqual(r["reason"], "already_active")
        await d.end(token="seg-1")


if __name__ == "__main__":
    unittest.main(verbosity=2)
