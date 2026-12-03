"""页式存储引擎：事务、缓冲页缓存、WAL 先行与备份。

执行顺序遵循 WAL 协议：

* ``txn.set``：先把 UPDATE 记录（含旧值/新值）追加并 fsync 到 WAL，
  再修改缓冲池中的页，并把页头 ``page_lsn`` 置为该记录 LSN；
* ``txn.commit``：先追加并 fsync COMMIT，然后才把本事务触碰的脏页
  刷到数据文件——因此“提交日志已 durable、页可能半写”是可注入的；
* ``db.flush_all`` 模拟检查点，可把未提交事务的脏页提前刷盘（steal），
  用于验证恢复阶段的回滚边界。
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

from .disk import SimulatedDisk, IOStats
from .page import PAGE_SIZE, SLOT_COUNT, Page
from .wal import (
    WalLog,
    KIND_BEGIN, KIND_UPDATE, KIND_COMMIT, KIND_ABORT,
    pack_begin, pack_update, pack_commit, pack_abort,
)


class Transaction:
    def __init__(self, db: "Database", txn_id: int):
        self.db = db
        self.tid = txn_id
        self.touched: set[int] = set()
        # (page, slot, old_key, old_value)，供显式 abort 内存回滚
        self.changes: list[tuple[int, int, int, bytes]] = []
        self.committed = False

    def set(self, page_id: int, slot: int, key: int, value: bytes) -> int:
        """更新一个槽位；返回该 UPDATE 记录的 LSN。"""
        value = bytes(value)
        page = self.db.get_page(page_id)
        old_key, old_value = page.get_slot(slot)
        lsn = self.db.wal.append(
            KIND_UPDATE,
            pack_update(self.tid, page_id, slot, key, old_key, old_value, value))
        # 日志落盘后才改页；页版本号绑定到这条日志 LSN
        page.set_slot(slot, key, value)
        page.page_lsn = lsn
        page.dirty = True
        self.touched.add(page_id)
        self.changes.append((page_id, slot, old_key, old_value))
        return lsn

    def commit(self) -> None:
        # COMMIT 先落盘；此后即使刷页时掉电，事务也必须在恢复后可见
        self.db.wal.append(KIND_COMMIT, pack_commit(self.tid))
        for pid in sorted(self.touched):
            self.db.flush_page(pid)  # 故障可能在此抛 PowerLoss
        self.committed = True
        self.db._drop_txn(self.tid)

    def abort(self) -> None:
        """干净回滚：内存中按旧值还原，再写 ABORT。"""
        for pid, slot, old_key, old_value in reversed(self.changes):
            page = self.db.get_page(pid)
            page.set_slot(slot, old_key, old_value)
            page.dirty = True
        self.db.wal.append(KIND_ABORT, pack_abort(self.tid))
        self.db._drop_txn(self.tid)


class Database:
    """一个数据库目录 = ``data.bin``（页文件）+ ``wal.log``（前写日志）。"""

    def __init__(self, root: str | Path, num_pages: int = 8,
                 stats: IOStats | None = None, page_size: int = PAGE_SIZE):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.num_pages = num_pages
        self.page_size = page_size
        self.stats = stats or IOStats()
        self.data_path = self.root / "data.bin"
        self.log_path = self.root / "wal.log"
        data_existed = self.data_path.exists()
        self.disk = SimulatedDisk(self.data_path, page_size, self.stats)
        self.disk.ensure_pages(num_pages)
        if not data_existed:
            # 全新数据文件：格式化每个页头（magic/page_id/page_lsn=0/CRC），
            # 之后引擎读到的都是校验合法的空页。
            for pid in range(num_pages):
                self.disk.write_page(pid, Page(pid))
        # 全新目录从 LSN=1 开始；崩溃后不会用 Database 重开同一目录
        # （恢复走 recovery.recover_smart，它按扫描最大 LSN 续号）。
        self.wal = WalLog(self.log_path, next_lsn=1, stats=self.stats)
        self.pages: dict[int, Page] = {}
        self.txns: dict[int, Transaction] = {}
        self._next_txn = 1

    # ---- 事务 -----------------------------------------------------------
    def begin(self) -> Transaction:
        tid = self._next_txn
        self._next_txn += 1
        self.wal.append(KIND_BEGIN, pack_begin(tid))
        txn = Transaction(self, tid)
        self.txns[tid] = txn
        return txn

    def _drop_txn(self, tid: int) -> None:
        self.txns.pop(tid, None)

    # ---- 页缓存 / 刷盘 --------------------------------------------------
    def get_page(self, page_id: int) -> Page:
        if page_id not in self.pages:
            raw = self.disk.read_page(page_id)
            self.pages[page_id] = Page(page_id, raw)
        return self.pages[page_id]

    def flush_page(self, page_id: int) -> None:
        page = self.pages.get(page_id)
        if page is None:
            return
        self.disk.write_page(page_id, page)
        page.dirty = False

    def flush_all(self) -> None:
        """检查点式刷盘：把所有脏页（含未提交事务的页）写回数据文件。"""
        for pid in sorted(self.pages):
            if self.pages[pid].dirty:
                self.flush_page(pid)

    # ---- 故障注入 ------------------------------------------------------
    def arm_torn_page(self, page_id: int, phase: str = "after_header") -> None:
        self.disk.arm_torn_page(page_id, phase)

    def arm_torn_log_append(self, prefix_bytes: int) -> None:
        self.wal.arm_torn_append(prefix_bytes)

    # ---- 备份 / 恢复 ----------------------------------------------------
    def backup(self, backup_dir: str | Path) -> Path:
        """一致性冷备份：先把所有脏页刷净，再复制数据文件并写清单。

        备份只包含数据文件快照；``wal.log`` 不进备份，备份之后的日志
        仍留在数据库目录，恢复备份后由恢复流程追放（replay）。
        """
        self.flush_all()
        backup_dir = Path(backup_dir)
        backup_dir.mkdir(parents=True, exist_ok=True)
        data_dst = backup_dir / "backup_data.bin"
        shutil.copyfile(self.data_path, data_dst)
        manifest = {
            "num_pages": self.num_pages,
            "page_size": self.page_size,
            "data_file": data_dst.name,
            # 备份点对应的 durable LSN（最后一条已追加日志的 LSN）
            "backup_lsn": self.wal.next_lsn - 1,
        }
        (backup_dir / "manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        return backup_dir

    # ---- 关闭 -----------------------------------------------------------
    def close(self, flush: bool = True) -> None:
        """正常关闭；``flush=False`` 用于模拟掉电后丢弃进程（绝不补刷）。"""
        if flush:
            self.flush_all()
        self.wal.close()
        self.disk.close()

    def abandon_after_crash(self) -> None:
        """模拟断电后的进程消失：只关描述符，不做任何额外写。"""
        try:
            self.wal.close()
        finally:
            self.disk.close()


def restore_backup(db_dir: str | Path, backup_dir: str | Path) -> Path:
    """用备份的数据文件覆盖数据库当前 data.bin（保留 wal.log）。"""
    db_dir = Path(db_dir)
    backup_dir = Path(backup_dir)
    manifest = json.loads((backup_dir / "manifest.json").read_text(encoding="utf-8"))
    src = backup_dir / manifest["data_file"]
    dst = db_dir / "data.bin"
    shutil.copyfile(src, dst)
    return dst


def read_disk_state(root: str | Path, num_pages: int,
                    page_size: int = PAGE_SIZE) -> tuple[dict, list[dict]]:
    """直接读数据文件，提取逻辑状态与每页头信息（不经过恢复逻辑）。"""
    root = Path(root)
    stats = IOStats()
    disk = SimulatedDisk(root / "data.bin", page_size, stats)
    state: dict[tuple[int, int], tuple[int, bytes]] = {}
    headers: list[dict] = []
    try:
        for pid in range(num_pages):
            raw = disk.read_page(pid)
            page = Page(pid, raw)
            ok, reason = page.verify()
            headers.append({
                "page": pid,
                "page_lsn": page.page_lsn,
                "crc_ok": ok,
                "verify": reason,
                "used_slots": len(page.used_slots()),
            })
            for slot in range(SLOT_COUNT):
                key, val = page.get_slot(slot)
                if key != 0 or val:
                    state[(pid, slot)] = (key, val)
    finally:
        disk.close()
    return state, headers
