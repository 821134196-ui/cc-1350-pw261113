"""固定大小页的二进制格式与校验。

页布局（小端，``struct`` 的 ``<`` 前缀表示不做对齐填充）::

    [0, 64)    PageHeader
               0   magic   4s   = b'PAG1'
               4   u16     fmt_version
               6   u16     header_size = 64
               8   u32     page_id
               12  u64     page_lsn   —— 本页内容已应用到的最后一条日志 LSN（页版本）
               20  u32     flags
               24  u16     slot_count
               26  u16     slot_size
               28  u32     crc32      —— 覆盖整页，计算时本字段按 0 处理
               32..63      保留
    [64, 2048) 定长槽位区，每个槽 72 字节::
               +0  u32 key（0 表示空槽）
               +4  u16 value 长度
               +6  bytes value[64]（定长上限）
               +70 2 字节填充

关键性质：CRC 把“页头（含 page_lsn）”和“页体”绑定成一个整体映像。
若一次页写被拆成 header / body 两次落盘且中间掉电，磁盘上可能出现
“新页头 + 旧页体”的混合页，此时仅比较 ``page_lsn >= 日志 LSN`` 会误判
为“已包含该更新”，而 CRC 校验必然失败——恢复必须重放修复。
"""
from __future__ import annotations

import struct
import zlib

PAGE_SIZE = 2048
HEADER_SIZE = 64
MAGIC = b"PAG1"
FMT_VERSION = 1

SLOT_COUNT = 16
VALUE_CAP = 64
SLOT_SIZE = 72  # 4(key) + 2(vlen) + 64(value) + 2(pad)

# 页头字段偏移
H_MAGIC = 0
H_VERSION = 4
H_HEADER_LEN = 6
H_PAGE_ID = 8
H_PAGE_LSN = 12
H_FLAGS = 20
H_SLOT_COUNT = 24
H_SLOT_SIZE = 26
H_CRC = 28


class PageFormatError(Exception):
    pass


def page_crc(buf: bytes | bytearray) -> int:
    """计算整页 CRC32；CRC 字段自身按零处理（在副本上计算，不改原缓冲）。"""
    tmp = bytearray(buf)
    struct.pack_into("<I", tmp, H_CRC, 0)
    return zlib.crc32(bytes(tmp)) & 0xFFFFFFFF


def read_header_lsn(raw: bytes | bytearray) -> int:
    """即使页已损坏也尽量读页头里的 page_lsn（仅用于诊断/修复记录）。"""
    if len(raw) >= H_PAGE_LSN + 8 and raw[H_MAGIC:H_MAGIC + 4] == MAGIC:
        return struct.unpack_from("<Q", raw, H_PAGE_LSN)[0]
    return 0


class Page:
    """内存中的一页；``buf`` 始终是完整 PAGE_SIZE 字节。"""

    def __init__(self, page_id: int, buf: bytes | bytearray | None = None):
        self.page_id = page_id
        if buf is None:
            self.buf = bytearray(PAGE_SIZE)
            self._init_header()
        else:
            if len(buf) != PAGE_SIZE:
                raise PageFormatError(
                    f"page {page_id}: buffer size {len(buf)} != {PAGE_SIZE}")
            self.buf = bytearray(buf)
        self.dirty = False

    def _init_header(self) -> None:
        b = self.buf
        b[H_MAGIC:H_MAGIC + 4] = MAGIC
        struct.pack_into("<HH", b, H_VERSION, FMT_VERSION, HEADER_SIZE)
        struct.pack_into("<I", b, H_PAGE_ID, self.page_id)
        struct.pack_into("<Q", b, H_PAGE_LSN, 0)
        struct.pack_into("<I", b, H_FLAGS, 0)
        struct.pack_into("<HH", b, H_SLOT_COUNT, SLOT_COUNT, SLOT_SIZE)
        struct.pack_into("<I", b, H_CRC, 0)

    # ---- 页头访问 -------------------------------------------------------
    @property
    def page_lsn(self) -> int:
        return struct.unpack_from("<Q", self.buf, H_PAGE_LSN)[0]

    @page_lsn.setter
    def page_lsn(self, value: int) -> None:
        struct.pack_into("<Q", self.buf, H_PAGE_LSN, value & 0xFFFFFFFFFFFFFFFF)

    @property
    def crc_stored(self) -> int:
        return struct.unpack_from("<I", self.buf, H_CRC)[0]

    def crc_calculated(self) -> int:
        return page_crc(self.buf)

    def seal(self) -> None:
        """写入最终 CRC（序列化落盘前调用）。"""
        struct.pack_into("<I", self.buf, H_CRC, page_crc(self.buf))

    def verify(self) -> tuple[bool, str]:
        """校验魔数/格式/页号/CRC。返回 (是否通过, 原因码)。"""
        if self.buf[H_MAGIC:H_MAGIC + 4] != MAGIC:
            return False, "bad-magic"
        version, header_len = struct.unpack_from("<HH", self.buf, H_VERSION)
        if version != FMT_VERSION or header_len != HEADER_SIZE:
            return False, "bad-header"
        header_pid = struct.unpack_from("<I", self.buf, H_PAGE_ID)[0]
        if header_pid != self.page_id:
            return False, f"page-id-mismatch(header={header_pid})"
        if self.crc_stored != self.crc_calculated():
            return False, "crc-mismatch"
        return True, "ok"

    # ---- 槽位访问 -------------------------------------------------------
    @staticmethod
    def slot_offset(slot: int) -> int:
        if not (0 <= slot < SLOT_COUNT):
            raise PageFormatError(f"slot {slot} out of range [0,{SLOT_COUNT})")
        return HEADER_SIZE + slot * SLOT_SIZE

    def get_slot(self, slot: int) -> tuple[int, bytes]:
        off = self.slot_offset(slot)
        key = struct.unpack_from("<I", self.buf, off)[0]
        vlen = struct.unpack_from("<H", self.buf, off + 4)[0]
        if vlen > VALUE_CAP:
            raise PageFormatError(f"slot {slot}: bad value length {vlen}")
        return key, bytes(self.buf[off + 6:off + 6 + vlen])

    def set_slot(self, slot: int, key: int, value: bytes) -> None:
        if len(value) > VALUE_CAP:
            raise PageFormatError(
                f"value too long: {len(value)} > {VALUE_CAP} (page {self.page_id} slot {slot})")
        off = self.slot_offset(slot)
        self.buf[off:off + SLOT_SIZE] = b"\x00" * SLOT_SIZE  # 清空整槽，避免旧字节残留
        struct.pack_into("<IH", self.buf, off, key & 0xFFFFFFFF, len(value))
        self.buf[off + 6:off + 6 + len(value)] = value

    def used_slots(self) -> list[tuple[int, int, bytes]]:
        out = []
        for s in range(SLOT_COUNT):
            key, val = self.get_slot(s)
            if key != 0 or val:
                out.append((s, key, val))
        return out

    def to_bytes(self, seal: bool = True) -> bytes:
        if seal:
            self.seal()
        return bytes(self.buf)


def state_snapshot(raw_pages: dict[int, bytes],
                    num_pages: int) -> dict[tuple[int, int], tuple[int, bytes]]:
    """从磁盘原始页字节提取逻辑状态：``(page, slot) -> (key, value)``。"""
    state: dict[tuple[int, int], tuple[int, bytes]] = {}
    for pid in range(num_pages):
        page = Page(pid, raw_pages[pid])
        for slot in range(SLOT_COUNT):
            key, val = page.get_slot(slot)
            if key != 0 or val:
                state[(pid, slot)] = (key, val)
    return state
