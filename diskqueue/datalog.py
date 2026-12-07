"""数据段日志（fast disk）：仅追加、长度前缀帧、CRC 校验、段滚动。

帧格式（大端）::

    magic   4B  b"DQ01"
    seq     8B  uint64，队列内单调
    length  4B  uint32，payload 字节数
    payload length B
    crc32   4B  覆盖 magic+seq+length+payload

恢复时逐段顺序扫描：完整且 CRC 正确的帧保留；第一个不完整帧（掉电只可能
截断最后一帧）之后的内容一律丢弃，保证段文件始终是合法帧的前缀。
"""
from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple

from .clock import Future
from .simdisk import SimDisk, VFile

MAGIC = b"DQ01"
HEADER = struct.Struct(">4sQI")   # magic, seq, length
CRC = struct.Struct(">I")
HEADER_SIZE = HEADER.size
CRC_SIZE = CRC.size


@dataclass
class Record:
    seq: int
    payload: bytes


def encode_frame(seq: int, payload: bytes) -> bytes:
    head = HEADER.pack(MAGIC, seq, len(payload))
    body = head + payload
    return body + CRC.pack(zlib.crc32(body) & 0xFFFFFFFF)


def _try_decode(buf: bytes, off: int) -> Tuple[Optional[Record], int]:
    """返回 (记录或 None, 下一偏移)。无法构成完整合法帧时返回 (None, off)。"""
    if len(buf) - off < HEADER_SIZE:
        return None, off
    magic, seq, length = HEADER.unpack_from(buf, off)
    frame_end = off + HEADER_SIZE + length + CRC_SIZE
    if magic != MAGIC or len(buf) < frame_end:
        return None, off
    body = buf[off:off + HEADER_SIZE + length]
    (crc,) = CRC.unpack_from(buf, off + HEADER_SIZE + length)
    if crc != (zlib.crc32(body) & 0xFFFFFFFF):
        return None, off
    payload = bytes(buf[off + HEADER_SIZE:off + HEADER_SIZE + length])
    return Record(seq=seq, payload=payload), frame_end


class DataLog:
    """管理一组滚动段的数据日志，后端为一块 :class:`SimDisk`。"""

    def __init__(self, disk: SimDisk, segment_bytes: int = 1 << 20,
                 segment_prefix: str = "seg-"):
        self.disk = disk
        self.segment_bytes = segment_bytes
        self.prefix = segment_prefix
        self.segments: List[str] = []          # 段文件名，按序
        self.active: Optional[VFile] = None
        self.active_name: Optional[str] = None
        self.active_bytes: int = 0
        # 带未 fsync 脏页的段（含滚动后仍脏的旧段）
        self._dirty_files: "set[str]" = set()
        # 单一在飞 flush 链：所有 flush 调用追加到同一串行链尾部，
        # 杜绝多个链并发操作同一段重放缓冲导致的提前完成
        self._flush_tail: Optional[Future] = None
        self._open_or_recover()

    # ---- 打开 / 恢复 ----
    def _open_or_recover(self) -> None:
        names = sorted(
            n for n in os.listdir(self.disk.root)
            if n.startswith(self.prefix)
        )
        for name in names:
            path = self.disk.path_of(name)
            with open(path, "rb") as fh:
                buf = fh.read()
            valid, next_off, n_frames = self._scan(buf)
            if not valid:
                # 截断尾部半帧
                with open(path, "r+b") as fh:
                    fh.truncate(next_off)
                    fh.flush()
                    os.fsync(fh.fileno())
            self.segments.append(name)
        if self.segments:
            self.active_name = self.segments[-1]
            self.active = self.disk.get_file(self.active_name)
            self.active_bytes = os.path.getsize(
                self.disk.path_of(self.active_name)
            )
        else:
            self._roll_locked(0)

    @staticmethod
    def _scan(buf: bytes) -> Tuple[bool, int, int]:
        off, n = 0, 0
        while True:
            rec, next_off = _try_decode(buf, off)
            if rec is None:
                break
            off, n = next_off, n + 1
        return (off == len(buf)), off, n

    def _roll_locked(self, index: int) -> None:
        name = f"{self.prefix}{index:06d}"
        self.segments.append(name)
        self.active_name = name
        self.active = self.disk.get_file(name)
        self.active_bytes = 0

    # ---- 写入 ----
    def append(self, seq: int, payload: bytes) -> int:
        """追加到活动段内存页，返回帧字节数（触发段滚动时自动开新段）。"""
        assert self.active is not None
        frame = encode_frame(seq, payload)
        if self.active_bytes > 0 and self.active_bytes + len(frame) > self.segment_bytes:
            # 旧段保持脏页，连同新段一起在下次 flush 时 fsync
            self._dirty_files.add(self.active_name)  # type: ignore[arg-type]
            self._roll_locked(len(self.segments))
        assert self.active is not None
        self.active.append(frame)
        self._dirty_files.add(self.active_name)  # type: ignore[arg-type]
        self.active_bytes += len(frame)
        return len(frame)

    def flush(self) -> Optional[Future]:
        """把当前所有脏段排入**唯一的在飞串行链**，返回本次入队的 Future。

        数据盘是单服务器队列，fsync 本就按提交顺序执行。本方法保证：

        * 全局只有一条 flush 链，新调用把脏段快照追加到链尾，
          绝不会出现两条链并发操作同一段的重放缓冲；
        * 段 fsync 失败时脏页进入该 VFile 的重放缓冲，原地重新武装
          并重试，成功后才推进链 —— 因此返回的 Future 成功时，
          它入队时覆盖的每一帧都已在真实文件中落盘；
        * 无脏页且链空闲时返回 None（无可等待的持久化动作）。
        """
        if not self._dirty_files:
            # 仍有在飞链时返回链尾，保证调用方可以等待前序持久化
            return self._flush_tail
        names = [n for n in self.segments if n in self._dirty_files]
        final: Future = Future(self.disk.clock)
        # 接到现有链尾：链空闲则立即启动，否则等前序彻底完成
        if self._flush_tail is None:
            self._flush_chain(names, 0, final)
        else:
            def _kickoff(_f: Future) -> None:
                # 前序完成后重新解析脏集合（期间可能又有新段变脏）
                fresh = [n for n in self.segments if n in self._dirty_files]
                if fresh:
                    self._flush_chain(fresh, 0, final)
                else:
                    final.set_result(None)
            self._flush_tail.add_done_callback(_kickoff)
        self._flush_tail = final

        def _clear_tail(f: Future) -> None:
            if self._flush_tail is final:
                self._flush_tail = None
        final.add_done_callback(_clear_tail)
        return final

    def _flush_chain(self, names: List[str], idx: int, final: Future) -> None:
        if idx >= len(names):
            final.set_result(None)
            return
        name = names[idx]
        vf = self.disk.get_file(name)
        if vf.dirty_bytes() == 0 and vf.replay_buffer:
            vf.rearm_replay()
        if vf.dirty_bytes() == 0:
            # 已被同盘更早的 fsync 顺带持久化
            self._dirty_files.discard(name)
            self._flush_chain(names, idx + 1, final)
            return
        self._dirty_files.discard(name)
        seg_fut = self.disk.fsync(vf, kind="data")

        def _seg_done(sf: Future) -> None:
            if sf.ok():
                self._flush_chain(names, idx + 1, final)
            else:
                # 失败：脏页在重放缓冲，重新置脏后从本段原地重试
                self._dirty_files.add(name)
                self._flush_chain(names, idx, final)

        seg_fut.add_done_callback(_seg_done)

    # ---- 读取 / 恢复视图 ----
    def read_all(self) -> List[Record]:
        """读取全部已持久化记录（恢复与校验使用）。"""
        out: List[Record] = []
        for name in self.segments:
            with open(self.disk.path_of(name), "rb") as fh:
                buf = fh.read()
            off = 0
            while True:
                rec, next_off = _try_decode(buf, off)
                if rec is None:
                    break
                out.append(rec)
                off = next_off
        return out

    def durable_bytes(self) -> int:
        total = 0
        for name in self.segments:
            total += os.path.getsize(self.disk.path_of(name))
        return total

    def close(self) -> None:
        for vf in list(self.disk._files.values()):
            vf.close()
