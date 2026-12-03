"""前写日志（WAL）：记录帧、CRC 校验、残缺尾扫描与追加。

帧格式（小端）::

    [0  u32] magic   = 0x57414C31 ("WAL1")
    [4  u32] payload_len
    [8  u32] crc32   对 kind+lsn+payload 计算
    [12 u8 ] kind
    [13 u64] lsn     单调递增，由追加器分配
    [21 ...] payload

扫描时遇到以下任一情况即停止，之前的完整记录构成“有效日志前缀”：
帧头不足、魔数错、长度越界、载荷不足（写了一半）、CRC 不符（半写/损坏）。
停止位置作为 ``torn_tail`` 报告——断电时正在追加的那条记录不会被当作
已提交，事务边界因此由 COMMIT 记录是否完整存在来裁定。
"""
from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass, field
from pathlib import Path

from .fault import PowerLoss

WAL_MAGIC = 0x57414C31

# 记录类型
KIND_BEGIN = 1
KIND_UPDATE = 2
KIND_COMMIT = 3
KIND_ABORT = 4
KIND_UNDO = 5      # 恢复阶段的补偿记录（CLR），携带要恢复的旧值
KIND_REPAIR = 6    # 页修复记录：校验失败的页经重放重建后落盘时登记

# 修复原因码（写入 REPAIR 载荷）
REPAIR_CRC_MISMATCH = 1
REPAIR_BAD_MAGIC = 2
REPAIR_BAD_HEADER = 3
REPAIR_PAGE_ID_MISMATCH = 4

FRAME_HEADER = struct.Struct("<IIIBQ")  # 4+4+4+1+8 = 21（'<' 不填充）
MAX_PAYLOAD = 1 << 20


# ---------------------------------------------------------------------------
# 载荷编解码
# ---------------------------------------------------------------------------
class Reader:
    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def u8(self) -> int:
        v = self.data[self.pos]
        self.pos += 1
        return v

    def u16(self) -> int:
        v = struct.unpack_from("<H", self.data, self.pos)[0]
        self.pos += 2
        return v

    def u32(self) -> int:
        v = struct.unpack_from("<I", self.data, self.pos)[0]
        self.pos += 4
        return v

    def u64(self) -> int:
        v = struct.unpack_from("<Q", self.data, self.pos)[0]
        self.pos += 8
        return v

    def blob(self) -> bytes:
        n = self.u16()
        v = self.data[self.pos:self.pos + n]
        self.pos += n
        return bytes(v)


def pack_begin(txn_id: int) -> bytes:
    return struct.pack("<Q", txn_id)


def unpack_begin(p: bytes) -> int:
    return struct.unpack("<Q", p)[0]


def pack_commit(txn_id: int) -> bytes:
    return struct.pack("<Q", txn_id)


def unpack_commit(p: bytes) -> int:
    return struct.unpack("<Q", p)[0]


def pack_abort(txn_id: int) -> bytes:
    return struct.pack("<Q", txn_id)


def unpack_abort(p: bytes) -> int:
    return struct.unpack("<Q", p)[0]


def pack_update(txn_id: int, page_id: int, slot: int, key: int,
                old_key: int, old_value: bytes, new_value: bytes) -> bytes:
    out = struct.pack("<QIHII", txn_id, page_id, slot, key, old_key)
    out += struct.pack("<H", len(old_value)) + old_value
    out += struct.pack("<H", len(new_value)) + new_value
    return out


@dataclass(frozen=True)
class UpdatePayload:
    txn: int
    page: int
    slot: int
    key: int
    old_key: int
    old: bytes
    new: bytes


def unpack_update(p: bytes) -> UpdatePayload:
    r = Reader(p)
    return UpdatePayload(txn=r.u64(), page=r.u32(), slot=r.u16(), key=r.u32(),
                         old_key=r.u32(), old=r.blob(), new=r.blob())


def pack_undo(txn_id: int, orig_lsn: int, page_id: int, slot: int,
              key: int, value: bytes) -> bytes:
    out = struct.pack("<QQIHI", txn_id, orig_lsn, page_id, slot, key)
    out += struct.pack("<H", len(value)) + value
    return out


@dataclass(frozen=True)
class UndoPayload:
    txn: int
    orig_lsn: int
    page: int
    slot: int
    key: int
    value: bytes


def unpack_undo(p: bytes) -> UndoPayload:
    r = Reader(p)
    return UndoPayload(txn=r.u64(), orig_lsn=r.u64(), page=r.u32(),
                       slot=r.u16(), key=r.u32(), value=r.blob())


def pack_repair(page_id: int, reason: int, observed_lsn: int,
                rebuilt_lsn: int, replayed: int) -> bytes:
    return struct.pack("<IBQQI", page_id, reason, observed_lsn,
                       rebuilt_lsn, replayed)


@dataclass(frozen=True)
class RepairPayload:
    page: int
    reason: int
    observed_lsn: int
    rebuilt_lsn: int
    replayed: int


def unpack_repair(p: bytes) -> RepairPayload:
    page, reason, observed, rebuilt, n = struct.unpack("<IBQQI", p)
    return RepairPayload(page, reason, observed, rebuilt, n)


KIND_NAMES = {
    KIND_BEGIN: "BEGIN",
    KIND_UPDATE: "UPDATE",
    KIND_COMMIT: "COMMIT",
    KIND_ABORT: "ABORT",
    KIND_UNDO: "UNDO/CLR",
    KIND_REPAIR: "REPAIR",
}


# ---------------------------------------------------------------------------
# 帧构建 / 扫描
# ---------------------------------------------------------------------------
def build_frame(lsn: int, kind: int, payload: bytes) -> bytes:
    body = struct.pack("<BQ", kind, lsn) + payload
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return FRAME_HEADER.pack(WAL_MAGIC, len(payload), crc, kind, lsn) + payload


@dataclass
class LogRecord:
    lsn: int
    kind: int
    payload: bytes
    frame_len: int


@dataclass
class TornTail:
    offset: int
    reason: str
    available: int
    needed: int

    def as_dict(self) -> dict:
        return {"offset": self.offset, "reason": self.reason,
                "available": self.available, "needed": self.needed}


@dataclass
class ScanResult:
    records: list[LogRecord] = field(default_factory=list)
    valid_bytes: int = 0
    file_size: int = 0
    torn: TornTail | None = None

    @property
    def max_lsn(self) -> int:
        return max((r.lsn for r in self.records), default=0)


def scan_wal(path: str | Path, stats=None) -> ScanResult:
    """顺序校验并扫描 WAL；遇残缺/损坏帧即停。"""
    data = Path(path).read_bytes()
    if stats is not None:
        stats.log_bytes_read += len(data)
    result = ScanResult(file_size=len(data))
    off = 0
    hdr_size = FRAME_HEADER.size
    while off < len(data):
        if len(data) - off < hdr_size:
            result.torn = TornTail(off, "truncated-frame-header",
                                   len(data) - off, hdr_size)
            break
        magic, plen, crc, kind, lsn = FRAME_HEADER.unpack_from(data, off)
        if magic != WAL_MAGIC:
            result.torn = TornTail(off, "bad-magic", len(data) - off, hdr_size)
            break
        if plen > MAX_PAYLOAD:
            result.torn = TornTail(off, "bad-payload-length",
                                   len(data) - off, hdr_size + plen)
            break
        frame_len = hdr_size + plen
        if len(data) - off < frame_len:
            result.torn = TornTail(off, "truncated-payload",
                                  len(data) - off, frame_len)
            break
        payload = data[off + hdr_size:off + frame_len]
        check_body = struct.pack("<BQ", kind, lsn) + payload
        if (zlib.crc32(check_body) & 0xFFFFFFFF) != crc:
            result.torn = TornTail(off, "crc-mismatch",
                                   len(data) - off, frame_len)
            break
        result.records.append(LogRecord(lsn, kind, payload, frame_len))
        off += frame_len
    result.valid_bytes = off
    return result


# ---------------------------------------------------------------------------
# 追加器
# ---------------------------------------------------------------------------
class WalLog:
    """WAL 追加器。每次 append 都带 CRC 并 fsync，保证日志先于页落盘。"""

    def __init__(self, path: str | Path, next_lsn: int = 1, stats=None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.stats = stats
        self.fd = os.open(str(self.path), os.O_RDWR | os.O_CREAT, 0o644)
        self.end_offset = os.fstat(self.fd).st_size
        self.next_lsn = next_lsn
        # 故障注入：下一次追加只写帧的前 N 字节后掉电（模拟半条日志）
        self.torn_prefix: int | None = None

    def arm_torn_append(self, prefix_bytes: int) -> None:
        self.torn_prefix = prefix_bytes

    def append(self, kind: int, payload: bytes, fsync: bool = True) -> int:
        lsn = self.next_lsn
        self.next_lsn += 1
        frame = build_frame(lsn, kind, payload)

        if self.torn_prefix is not None:
            n = min(self.torn_prefix, len(frame))
            os.pwrite(self.fd, frame[:n], self.end_offset)
            os.fsync(self.fd)
            if self.stats is not None:
                self.stats.log_bytes_written += n
            prefix = self.torn_prefix
            self.torn_prefix = None
            raise PowerLoss(
                "wal-torn-append",
                detail=f"log lsn={lsn} kind={KIND_NAMES.get(kind, kind)} "
                       f"frame {len(frame)}B only {n}B written (armed={prefix})")

        os.pwrite(self.fd, frame, self.end_offset)
        self.end_offset += len(frame)
        if fsync:
            os.fsync(self.fd)
        if self.stats is not None:
            self.stats.log_records_written += 1
            self.stats.log_bytes_written += len(frame)
        return lsn

    def close(self) -> None:
        os.close(self.fd)
