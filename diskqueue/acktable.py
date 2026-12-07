"""确认表（slow disk）：双槽原子发布。

确认表不是追加日志，而是"当前确认水位"的状态文件。直接原地重写会在
掉电时留下撕裂文件，因此采用两个槽位轮流发布：

* 每个槽是一次完整的整体重写（rewrite + fsync），头部带代数 generation
  与 CRC，损坏 / 不完整的槽在恢复时直接判无效；
* 第 g 代写入槽 ``g % 2``，发布成功后旧槽仍保留着 g-1 或更早的完整版本；
* 任何时刻掉电，至少一个槽是完整的，恢复时取 generation 最大的有效槽。

"一次确认落盘前保证覆盖的数据都可恢复"由调度器保证：
ack flush 与 data flush 之间存在显式依赖边，ack fsync 提交时，
对应数据帧必然已经在数据盘成功 fsync。
"""
from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass
from typing import List, Optional, Tuple

from .clock import Future
from .simdisk import SimDisk, VFile

SLOT_PREFIX = "ack-slot-"
# 头部: magic(4) generation(8) watermark(8) n_acked(8) length(4)
_HEAD = struct.Struct(">4sQQQI")
_MAGIC = b"DQAK"


@dataclass
class AckState:
    generation: int
    watermark: int          # 连续确认高水位（<= watermark 全部已确认）
    acked_seqs: List[int]   # 超过水位之外的离散确认（乱序确认）

    def encode(self) -> bytes:
        seqs = sorted(s for s in self.acked_seqs if s > self.watermark)
        body = struct.pack(">%dQ" % len(seqs), *seqs) if seqs else b""
        head = _HEAD.pack(_MAGIC, self.generation, self.watermark,
                          len(self.acked_seqs), len(body))
        blob = head + body
        return blob + struct.pack(">I", zlib.crc32(blob) & 0xFFFFFFFF)

    @staticmethod
    def decode(buf: bytes) -> Optional["AckState"]:
        if len(buf) < _HEAD.size + 4:
            return None
        magic, gen, wm, _n, body_len = _HEAD.unpack_from(buf, 0)
        if magic != _MAGIC or len(buf) != _HEAD.size + body_len + 4:
            return None
        blob = buf[:_HEAD.size + body_len]
        (crc,) = struct.unpack_from(">I", buf, _HEAD.size + body_len)
        if crc != (zlib.crc32(blob) & 0xFFFFFFFF):
            return None
        if body_len % 8 != 0:
            return None
        body = buf[_HEAD.size:_HEAD.size + body_len]
        try:
            seqs = (list(struct.unpack(">%dQ" % (body_len // 8), body))
                    if body_len else [])
        except struct.error:
            return None
        return AckState(generation=gen, watermark=wm, acked_seqs=seqs)


class AckTable:
    """双槽确认表，后端为另一块 :class:`SimDisk`。"""

    def __init__(self, disk: SimDisk):
        self.disk = disk
        self.slot_names = [SLOT_PREFIX + "0", SLOT_PREFIX + "1"]
        self._slots: List[Optional[VFile]] = [None, None]
        self.state: AckState = self._recover()
        self._dirty = False

    def slot(self, idx: int) -> VFile:
        vf = self._slots[idx]
        if vf is None:
            vf = self.disk.get_file(self.slot_names[idx])
            self._slots[idx] = vf
        return vf

    # ---- 恢复 ----
    def _recover(self) -> AckState:
        candidates: List[AckState] = []
        for name in self.slot_names:
            path = self.disk.path_of(name)
            if not os.path.exists(path):
                continue
            with open(path, "rb") as fh:
                buf = fh.read()
            st = AckState.decode(buf)
            if st is not None:
                candidates.append(st)
        if not candidates:
            return AckState(generation=0, watermark=0, acked_seqs=[])
        return max(candidates, key=lambda s: s.generation)

    # ---- 状态更新 ----
    @property
    def watermark(self) -> int:
        return self.state.watermark

    def is_acked(self, seq: int) -> bool:
        return seq <= self.state.watermark or seq in self.state.acked_seqs

    def acknowledge(self, seqs) -> bool:
        """合入一批确认，推进水位。返回状态是否发生变化。"""
        current = set(self.state.acked_seqs)
        wm = self.state.watermark
        changed = False
        for s in seqs:
            if s <= wm or s in current:
                continue
            current.add(s)
            changed = True
        # 推进连续水位

        while (wm + 1) in current:
            wm += 1
            current.discard(wm)
        if wm != self.state.watermark:
            changed = True
        if changed:
            self.state = AckState(
                generation=self.state.generation + 1,
                watermark=wm,
                acked_seqs=sorted(current),
            )
            self._dirty = True
        return changed

    def dirty(self) -> bool:
        return self._dirty

    def flush(self) -> Optional[Future]:
        """整体重写目标槽并 fsync；无变更返回 None。"""
        if not self._dirty:
            return None
        idx = self.state.generation % 2
        vf = self.slot(idx)
        if vf.dirty_bytes() == 0:
            if vf.replay_buffer:
                # 上一次 fsync 失败：重放缓冲保留着整槽内容，重新武装
                vf.rearm_replay()
            else:
                # 新内容尚未写入页缓冲
                vf.rewrite(self.state.encode())
        fut = self.disk.fsync(vf, kind="ack")

        def _done(f: Future) -> None:
            if f.ok():
                self._dirty = False
            # 失败时脏页转入重放缓冲，_dirty 保留，调度器稍后重试

        fut.add_done_callback(_done)
        return fut

    def durable_state(self) -> AckState:
        """直接从真实文件读取当前最佳槽（断言/审计使用）。"""
        candidates = []
        for name in self.slot_names:
            path = self.disk.path_of(name)
            if not os.path.exists(path):
                continue
            with open(path, "rb") as fh:
                st = AckState.decode(fh.read())
            if st is not None:
                candidates.append(st)
        if not candidates:
            return AckState(0, 0, [])
        return max(candidates, key=lambda s: s.generation)
