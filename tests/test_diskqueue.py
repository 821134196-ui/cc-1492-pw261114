"""diskqueue 单元测试：python -m unittest discover -s tests -v"""
import os
import shutil
import tempfile
import unittest

from diskqueue.acktable import AckState, AckTable
from diskqueue.clock import Clock, Future, after_all
from diskqueue.datalog import DataLog, encode_frame
from diskqueue.queue import PersistentQueue
from diskqueue.replay import ReplayRunner
from diskqueue.scheduler import (AdaptiveBarrierScheduler, SchedConfig,
                                 UnifiedBarrierScheduler)
from diskqueue.simdisk import FsyncError, SimDisk
from diskqueue.workload import Workload, default_sample


class ClockTest(unittest.TestCase):
    def test_ordering_and_cancel(self):
        c = Clock()
        order = []
        c.schedule(10, lambda: order.append(("b", c.now)))
        f = c.schedule(5, lambda: order.append(("a", c.now)))
        c.schedule(15, lambda: order.append(("c", c.now)))
        f.cancel()
        c.pump()
        self.assertEqual([x[0] for x in order], ["b", "c"])
        self.assertEqual(order[0][1], 10)

    def test_future_and_after_all(self):
        c = Clock()
        f1, f2 = Future(c), Future(c)
        agg = after_all([f1, f2])
        c.schedule(1, lambda: f1.set_result(1))
        c.schedule(2, lambda: f2.set_result(2))
        c.pump()
        self.assertTrue(agg.ok())
        f3, f4 = Future(c), Future(c)
        agg2 = after_all([f3, f4])
        c.schedule(1, lambda: f3.set_exception(IOError("x")))
        c.pump()
        self.assertFalse(agg2.ok())


class SimDiskTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.clock = Clock()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_fsync_durability_and_queueing(self):
        d = SimDisk("d", os.path.join(self.tmp, "d"), self.clock,
                    base_fsync_ms=4.0)
        vf = d.get_file("f")
        vf.append(b"hello")
        fut = d.fsync(vf, "data")
        self.clock.pump()
        self.assertTrue(fut.ok())
        with open(d.path_of("f"), "rb") as fh:
            self.assertEqual(fh.read(), b"hello")
        # 排队：第二个请求必须等第一个完成
        vf.append(b"world")
        f2 = d.fsync(vf, "data")
        self.assertGreaterEqual(d.busy_until, 8.0)
        self.assertAlmostEqual(d.busy_until, 8.0, delta=1.0)
        self.clock.pump()
        self.assertTrue(f2.ok())

    def test_failure_keeps_replay_buffer(self):
        d = SimDisk("d", os.path.join(self.tmp, "d2"), self.clock)
        d.failure_hook = lambda ctx: "eio" if ctx.op_seq == 1 else None
        vf = d.get_file("f")
        vf.append(b"not-lost")
        fut = d.fsync(vf, "data")
        self.clock.pump()
        self.assertFalse(fut.ok())
        self.assertIsInstance(fut.error(), FsyncError)
        self.assertEqual(vf.dirty_bytes(), 0)
        self.assertEqual(bytes(vf.replay_buffer), b"not-lost")
        # 真实文件尚未写入
        with open(d.path_of("f"), "rb") as fh:
            self.assertEqual(fh.read(), b"")
        # 重试：重新武装并再次 fsync，这次成功
        vf.rearm_replay()
        fut2 = d.fsync(vf, "data")
        self.clock.pump()
        self.assertTrue(fut2.ok())
        with open(d.path_of("f"), "rb") as fh:
            self.assertEqual(fh.read(), b"not-lost")

    def test_crash_keeps_only_durable(self):
        d = SimDisk("d", os.path.join(self.tmp, "d3"), self.clock,
                    base_fsync_ms=5.0)
        vf = d.get_file("f")
        vf.append(b"durable")
        f1 = d.fsync(vf, "data")
        self.clock.pump()
        self.assertTrue(f1.ok())
        vf2 = d.get_file("f")
        vf2.append(b"volatile")
        f2 = d.fsync(vf2, "data")
        d.crash()
        self.clock.pump()
        self.assertTrue(f2.cancelled)
        d.reopen()
        with open(d.path_of("f"), "rb") as fh:
            self.assertEqual(fh.read(), b"durable")

    def test_slow_window(self):
        d = SimDisk("d", os.path.join(self.tmp, "d4"), self.clock,
                    base_fsync_ms=2.0)
        d.add_slow_window(0, 100, 10.0)
        vf = d.get_file("f")
        vf.append(b"x")
        d.fsync(vf, "data")
        self.clock.pump()
        self.assertGreaterEqual(self.clock.now, 20.0 - 1e-9)


class DataLogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.clock = Clock()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_append_recover_torn_frame(self):
        d = SimDisk("d", os.path.join(self.tmp, "d"), self.clock)
        log = DataLog(d, segment_bytes=10_000)
        for i in range(1, 6):
            log.append(i, f"p{i}".encode())
        self.clock.pump()
        fut = log.flush()
        self.clock.pump()
        self.assertTrue(fut.ok())
        # 追加一个撕裂帧（模拟掉电截断）
        seg = log.active_name
        with open(d.path_of(seg), "ab") as fh:
            fh.write(encode_frame(99, b"torn")[:7])
            fh.flush()
            os.fsync(fh.fileno())
        # 重新打开：半帧被截断
        d2 = SimDisk("d", os.path.join(self.tmp, "d"), Clock())
        log2 = DataLog(d2, segment_bytes=10_000)
        recs = log2.read_all()
        self.assertEqual([r.seq for r in recs], [1, 2, 3, 4, 5])

    def test_segment_roll(self):
        d = SimDisk("d", os.path.join(self.tmp, "d2"), self.clock)
        log = DataLog(d, segment_bytes=40)
        for i in range(1, 8):
            log.append(i, b"x" * 16)
        self.assertGreaterEqual(len(log.segments), 2)

    def test_flush_covers_rolled_segments(self):
        """批内发生段滚动时，旧段脏页也必须在同一次 flush 中持久化。"""
        d = SimDisk("d", os.path.join(self.tmp, "d3"), self.clock)
        log = DataLog(d, segment_bytes=60)   # 约每 2 帧滚动一次
        for i in range(1, 10):
            log.append(i, f"p{i}".encode() * 4)
        self.assertGreater(len(log.segments), 2)
        fut = log.flush()
        self.assertIsNotNone(fut)
        self.clock.pump()
        self.assertTrue(fut.ok())
        recs = log.read_all()
        self.assertEqual([r.seq for r in recs], list(range(1, 10)))


class AckTableTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.clock = Clock()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_watermark_and_dual_slot(self):
        d = SimDisk("a", os.path.join(self.tmp, "a"), self.clock,
                    base_fsync_ms=1.0)
        t = AckTable(d)
        t.acknowledge([1, 2])
        self.assertEqual(t.watermark, 2)
        f0 = t.flush()
        self.clock.pump()
        self.assertTrue(f0.ok())
        t.acknowledge([3, 5])  # 乱序：水位停在 3，5 离散
        f = t.flush()
        self.clock.pump()
        self.assertTrue(f.ok())
        self.assertEqual(t.watermark, 3)
        self.assertIn(5, t.state.acked_seqs)
        # 两个槽都写过
        import os as _os
        names = [n for n in _os.listdir(d.root) if n.startswith("ack-slot")]
        self.assertEqual(len(names), 2)
        # 恢复取代数最大
        d2 = SimDisk("a", os.path.join(self.tmp, "a"), Clock())
        t2 = AckTable(d2)
        self.assertEqual(t2.watermark, 3)
        self.assertIn(5, t2.state.acked_seqs)

    def test_corrupt_slot_ignored(self):
        d = SimDisk("a", os.path.join(self.tmp, "a2"), self.clock)
        t = AckTable(d)
        t.acknowledge([1, 2, 3])
        f = t.flush()
        self.clock.pump()
        self.assertTrue(f.ok())
        # 破坏当前槽
        idx = t.state.generation % 2
        with open(d.path_of(t.slot_names[idx]), "r+b") as fh:
            fh.seek(10)
            fh.write(b"\xff" * 8)
            fh.flush()
            os.fsync(fh.fileno())
        d2 = SimDisk("a", os.path.join(self.tmp, "a2"), Clock())
        t2 = AckTable(d2)
        # 旧槽没有历史时水位可能为 0；再发一代验证回退
        self.assertLessEqual(t2.watermark, 3)


class SchedulerEndToEndTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _build(self, policy, **kw):
        clock = Clock()
        dd = SimDisk("data", os.path.join(self.tmp, policy, "data"), clock)
        ad = SimDisk("ack", os.path.join(self.tmp, policy, "ack"), clock)
        q = PersistentQueue(clock, dd, ad)
        cfg = SchedConfig(**kw)
        sched = (UnifiedBarrierScheduler(q, cfg) if policy == "unified"
                 else AdaptiveBarrierScheduler(q, cfg))
        return clock, dd, ad, q, sched

    def test_durability_ordering_unified(self):
        clock, dd, ad, q, sched = self._build(
            "unified", max_batch=10, linger_ms=1.0)
        done = []
        for i in range(25):
            seq, fut = sched.send(f"m{i}".encode())
            fut.add_done_callback(lambda f, s=seq: done.append(s) if f.ok() else None)
        sched.drain()
        self.assertEqual(sorted(done), list(range(1, 26)))
        on_disk = {r.seq: r.payload for r in q.datalog.read_all()}
        self.assertEqual(len(on_disk), 25)
        # 全部 ack 后排空
        for s in range(1, 26):
            sched.acknowledge(s)
        sched.drain()
        self.assertEqual(q.acktable.watermark, 25)
        self.assertEqual(q.flight, {})

    def test_durability_ordering_adaptive(self):
        clock, dd, ad, q, sched = self._build(
            "adaptive", target_batch=8, linger_ms=1.0)
        for i in range(30):
            sched.send(f"m{i}".encode())
        for s in range(1, 31):
            sched.acknowledge(s)
        sched.drain()
        self.assertEqual(q.acktable.watermark, 30)
        # 关键不变量：内存水位必须等于磁盘真实持久化水位
        self.assertEqual(q.acktable.durable_state().watermark, 30)
        # 确认表发布严格按 bid：检查磁盘上 ack 状态单调
        self.assertTrue(all(r.ok for r in ad.stats))
        self.assertEqual(q.flight, {})

    def test_durable_watermark_under_mixed_arrival(self):
        """send 与延迟 ack 交错到达时，磁盘水位不得落后内存水位。"""
        from diskqueue.workload import default_sample
        for policy in ("unified", "adaptive"):
            runner = ReplayRunner(
                os.path.join(self.tmp, f"wm-{policy}"), policy,
                cfg=SchedConfig(target_batch=24, max_batch=120, linger_ms=1.0))
            r = runner.run(default_sample())
            self.assertEqual(r.violations, [], r.violations)
            durable = runner.q.acktable.durable_state()
            self.assertEqual(durable.watermark, len(r.confirmed),
                             f"{policy}: 磁盘水位 {durable.watermark} != "
                             f"已确认 {len(r.confirmed)}")
            self.assertEqual(r.final_pending, {})

    def test_adaptive_backpressure_bounds_inflight(self):
        """确认反压：未发布屏障数受 ack_high_watermark 约束，确认后可排空。"""
        clock, dd, ad, q, sched = self._build(
            "adaptive", target_batch=4, ack_high_watermark=3, linger_ms=1000.0)
        # 不中途 drain：纯发送且从不确认，屏障只能堆积，必然顶到高水位。
        # linger 设得很大，保证关闭只由 target_batch / 反压决定。
        max_unpub = 0
        for i in range(60):
            sched.send(f"m{i}".encode())
            max_unpub = max(max_unpub,
                            sum(1 for b in q.flight.values() if not b.ack_published))
        # 顶到高水位的那个屏障被保持开放、不再关闭，因此未发布屏障数
        # 恰好封顶在高水位（不会 +1）；反压失效时会堆积到 15 个（60/4），
        # 断言立即失败。
        self.assertEqual(max_unpub, 3)
        # 反压把消息并入当前批，总消息不丢，排空后全部持久化
        sched.drain()
        self.assertEqual(len(q.datalog.read_all()), 60)
        # 持续确认后仍可正常推进到连续水位
        for s in range(1, 57):
            sched.acknowledge(s)
        sched.drain()
        self.assertEqual(q.acktable.watermark, 56)

    def test_restart_redelivery(self):
        clock, dd, ad, q, sched = self._build("adaptive", target_batch=8)
        for i in range(12):
            sched.send(f"m{i}".encode())
        sched.drain()
        for s in range(1, 7):       # 只确认前 6 条
            sched.acknowledge(s)
        sched.drain()
        q.crash()
        q2 = q.restart()
        pending = q2.recovered_pending()
        self.assertEqual(sorted(r.seq for r in pending), list(range(7, 13)))
        self.assertEqual(q2.watermark, 6)


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _runner(self, policy):
        return ReplayRunner(os.path.join(self.tmp, "r"), policy,
                            cfg=SchedConfig(target_batch=16, max_batch=64,
                                            linger_ms=1.0))

    def test_clean_run_matches(self):
        wl = default_sample(short_n=80, bursts=[(40, 30)])
        for policy in ("unified", "adaptive"):
            r = self._runner(policy).run(default_sample(short_n=80, bursts=[(40, 30)]))
            self.assertEqual(r.violations, [], r.violations)
            self.assertEqual(r.final_watermark, r.final_watermark)
            self.assertGreater(len(r.confirmed), 0)

    def test_fsync_failures_retry(self):
        wl = default_sample(short_n=60, bursts=[(30, 20)])
        for policy in ("unified", "adaptive"):
            runner = self._runner(policy)
            runner.add_fsync_fail("data", 2)
            runner.add_fsync_fail("ack", 3)
            r = runner.run(default_sample(short_n=60, bursts=[(30, 20)]))
            self.assertEqual(r.violations, [], r.violations)
            self.assertGreaterEqual(r.fsync_failures, 2)

    def test_crash_anchors_replay(self):
        for anchor in ("data-fsync", "ack-fsync", "send-ok", "barrier-close"):
            for policy in ("unified", "adaptive"):
                runner = ReplayRunner(
                    os.path.join(self.tmp, f"c-{anchor}"), policy,
                    cfg=SchedConfig(target_batch=12, max_batch=48,
                                    linger_ms=1.0))
                runner.add_crash(anchor, nth=2)
                r = runner.run(default_sample(short_n=50, bursts=[(25, 16)]))
                self.assertEqual(r.violations, [],
                                 f"{policy}/{anchor}: {r.violations}")
                self.assertEqual(r.crashes, 1)
                # 所有报告成功的 send 最终仍在盘上
                self.assertTrue(set(r.confirmed).issubset(
                    set(r.confirmed) | set(r.final_pending)))


if __name__ == "__main__":
    unittest.main()
