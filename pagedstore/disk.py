"""模拟块设备（数据文件）与 I/O 计数。

真实磁盘上一次 ``write(page)`` 也可能在任意字节边界断开；原型把页写
显式建模为两次设备段写，以便确定性地制造“页头与内容跨两次写入”的
半写页：

1. ``pwrite`` 页头段 ``[0, HEADER_SIZE)`` 并 fsync；
2. 故障点 ``after_header``：此刻掉电 → 新页头（含新 page_lsn 与新 CRC）
   已持久化，页体仍是旧映像；
3. ``pwrite`` 页体段 ``[HEADER_SIZE, PAGE_SIZE)`` 并 fsync；
   或在 ``body_half`` 故障点只写半个页体后掉电。

所有 I/O 计数集中在 :class:`IOStats`，供“全量重放 vs 版本确认跳过”
的读写对比使用。
"""
from __future__ import annotations

import os
from dataclasses import dataclass, asdict

from .fault import PowerLoss
from .page import PAGE_SIZE, HEADER_SIZE, Page


@dataclass
class IOStats:
    # 数据页逻辑 I/O（一次 read_page / write_page 计 1）
    page_reads: int = 0
    page_writes: int = 0
    bytes_read: int = 0
    bytes_written: int = 0          # 按完整页大小计的逻辑字节
    segment_writes: int = 0         # 实际设备段写次数（页头/页体分开）
    partial_bytes: int = 0          # 故障时实际落盘的残缺字节
    # 日志 I/O
    log_reads: int = 0
    log_writes: int = 0             # 完整追加的记录数
    log_records_written: int = 0
    log_bytes_read: int = 0
    log_bytes_written: int = 0

    def as_dict(self) -> dict:
        return asdict(self)

    def data_io_summary(self) -> dict:
        return {
            "page_reads": self.page_reads,
            "page_writes": self.page_writes,
            "logical_bytes_read": self.page_reads * PAGE_SIZE,
            "logical_bytes_written": self.page_writes * PAGE_SIZE,
            "segment_writes": self.segment_writes,
        }


class SimulatedDisk:
    """基于单个普通文件的模拟页设备；用 pread/pwrite 定位访问。"""

    def __init__(self, path: str, page_size: int = PAGE_SIZE,
                 stats: IOStats | None = None):
        self.path = os.fspath(path)
        self.page_size = page_size
        self.stats = stats or IOStats()
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o644)
        # 故障武装：(page_id, phase)；phase ∈ {"after_header", "body_half"}
        self.armed: tuple[int, str] | None = None
        self.fired = False

    # ---- 生命周期 -------------------------------------------------------
    def ensure_pages(self, num_pages: int) -> None:
        need = num_pages * self.page_size
        if os.fstat(self.fd).st_size < need:
            os.ftruncate(self.fd, need)

    def close(self) -> None:
        os.close(self.fd)

    # ---- 故障注入 -------------------------------------------------------
    def arm_torn_page(self, page_id: int, phase: str = "after_header") -> None:
        if phase not in ("after_header", "body_half"):
            raise ValueError(f"unknown fault phase {phase!r}")
        self.armed = (page_id, phase)
        self.fired = False

    def _crash_if_armed(self, phase: str, page_id: int) -> None:
        if (not self.fired and self.armed is not None
                and self.armed[0] == page_id and self.armed[1] == phase):
            self.fired = True
            os.fsync(self.fd)  # 保证已写段确实留在磁盘上
            raise PowerLoss(
                "torn-page-write", page_id=page_id, phase=phase,
                detail=("页头段已落盘、页体未写" if phase == "after_header"
                        else "页体只写了一半"))

    # ---- 页 I/O ---------------------------------------------------------
    def read_page(self, page_id: int) -> bytes:
        offset = page_id * self.page_size
        chunks = []
        remaining = self.page_size
        pos = offset
        while remaining > 0:
            chunk = os.pread(self.fd, remaining, pos)
            if not chunk:
                break
            chunks.append(chunk)
            pos += len(chunk)
            remaining -= len(chunk)
        raw = b"".join(chunks)
        if len(raw) != self.page_size:
            raise IOError(
                f"short read page {page_id}: {len(raw)}/{self.page_size} "
                f"at {self.path}")
        self.stats.page_reads += 1
        self.stats.bytes_read += self.page_size
        return raw

    def write_page(self, page_id: int, page: Page) -> None:
        """把整页按“页头段 + 页体段”两次落盘；故障点可制造半写页。"""
        buf = page.to_bytes(seal=True)
        if len(buf) != self.page_size:
            raise ValueError("page buffer size mismatch")
        offset = page_id * self.page_size
        header = buf[:HEADER_SIZE]
        body = buf[HEADER_SIZE:]

        # 第一次设备写：页头（含 page_lsn 与整页 CRC）
        os.pwrite(self.fd, header, offset)
        os.fsync(self.fd)
        self.stats.segment_writes += 1

        # 故障点 A：新页头已持久化，页体还是旧映像
        self._crash_if_armed("after_header", page_id)

        if self.armed is not None and self.armed[0] == page_id \
                and self.armed[1] == "body_half" and not self.fired:
            # 故障点 B：页体只写前一半（文件已预分配，后半仍是旧字节）
            half = len(body) // 2
            os.pwrite(self.fd, body[:half], offset + HEADER_SIZE)
            os.fsync(self.fd)
            self.stats.segment_writes += 1
            self.stats.partial_bytes += HEADER_SIZE + half
            self._crash_if_armed("body_half", page_id)
            return  # 不会到达（_crash_if_armed 必抛）

        # 第二次设备写：页体
        os.pwrite(self.fd, body, offset + HEADER_SIZE)
        os.fsync(self.fd)
        self.stats.segment_writes += 1

        self.stats.page_writes += 1
        self.stats.bytes_written += self.page_size
