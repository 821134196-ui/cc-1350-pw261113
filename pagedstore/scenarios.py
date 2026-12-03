"""可复现的故障场景构造与状态核对。

所有 builder 都在一个全新目录里运行“带故障的工作负载”，捕获
:class:`PowerLoss` 后只关闭文件描述符（绝不补刷），留下真实的崩溃镜像：

* :func:`build_integrated_crash` —— 断电留下半写页（页头新/页体旧），
  同时包含已提交多页事务 T1/T2 与一个已刷盘但未提交的多页事务 T3；
* :func:`build_backup_restore` —— 备份后继续写事务并制造半写页，
  然后恢复备份数据文件、保留 WAL，验证“备份恢复后追放日志”；
* :func:`build_benchmark` —— 253 条 UPDATE、12 页、热点重复更新，
  末尾制造一个 CRC 必失败的半写页，用于全量 vs 版本跳过的 I/O 对比；
* :func:`build_torn_commit_log` —— COMMIT 帧只写一半即掉电，
  验证日志校验与事务边界裁定。
"""
from __future__ import annotations

import shutil
from dataclasses import dataclass, field
from pathlib import Path

from .engine import Database, restore_backup
from .fault import PowerLoss


@dataclass
class BuiltCase:
    name: str
    root: Path
    num_pages: int
    expected: dict[tuple[int, int], tuple[int, bytes]]
    crash: dict | None = None
    backup_dir: Path | None = None
    description: str = ""
    meta: dict = field(default_factory=dict)


def _reset(path: str | Path) -> Path:
    path = Path(path)
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    return path


def _catch_crash(db: Database) -> dict | None:
    """上下文式用法的辅助：实际捕获在各 builder 内显式 try/except。"""
    return None


def compare_expected(state: dict, expected: dict) -> list[str]:
    """比对 ``read_disk_state`` 的结果与期望逻辑状态，返回差异列表。"""
    problems: list[str] = []
    keys = set(state) | set(expected)
    for key in sorted(keys):
        got = state.get(key)
        want = expected.get(key)
        if got != want:
            problems.append(
                f"slot {key}: got={got!r} want={want!r}")
    return problems


def build_integrated_crash(root: str | Path) -> BuiltCase:
    """场景一：半写页 + 多页事务 + 未提交事务的页已被检查点刷盘。"""
    root = _reset(root)
    num_pages = 8
    db = Database(root, num_pages=num_pages)
    crash_info: dict | None = None
    txn_ids: dict[str, int] = {}
    try:
        # T0：初始化数据（每页 slot0 一条种子，全部走 WAL）
        t0 = db.begin()
        txn_ids["init_seed"] = t0.tid
        for p in range(num_pages):
            t0.set(p, 0, 1000 + p, f"seed-p{p}".encode())
        t0.commit()

        # T1：已提交的三页事务（恢复后必须完整出现）
        t1 = db.begin()
        txn_ids["committed_3page_a"] = t1.tid
        t1.set(0, 1, 1001, b"T1-p0-v1")
        t1.set(1, 1, 1002, b"T1-p1-v1")
        t1.set(2, 1, 1003, b"T1-p2-v1")
        t1.commit()

        # T3：未提交的两页事务；用检查点把它的脏页提前刷盘（steal）
        t3 = db.begin()
        txn_ids["loser_steal_2page"] = t3.tid
        t3.set(3, 1, 1004, b"T3-p3-EVIL")
        t3.set(4, 1, 1005, b"T3-p4-EVIL")
        db.flush_all()

        # T2：已提交的多页事务；刷 page 5 时在“页头写完/页体未写”处掉电
        t2 = db.begin()
        txn_ids["committed_torn_flush"] = t2.tid
        t2.set(5, 1, 1006, b"T2-p5-A")
        t2.set(5, 2, 1008, b"T2-p5-B")
        t2.set(6, 1, 1007, b"T2-p6-NEW")
        t2.set(7, 1, 1009, b"T2-p7-NEW")
        db.arm_torn_page(5, "after_header")
        t2.commit()
    except PowerLoss as exc:
        crash_info = {"kind": exc.kind, "page": exc.page_id,
                      "phase": exc.phase, "detail": str(exc)}
    finally:
        db.abandon_after_crash()

    expected: dict[tuple[int, int], tuple[int, bytes]] = {}
    for p in range(num_pages):
        expected[(p, 0)] = (1000 + p, f"seed-p{p}".encode())
    expected[(0, 1)] = (1001, b"T1-p0-v1")
    expected[(1, 1)] = (1002, b"T1-p1-v1")
    expected[(2, 1)] = (1003, b"T1-p2-v1")
    # page3/4 slot1 属于未提交 T3，撤销后回到空槽，因此不在 expected 中
    expected[(5, 1)] = (1006, b"T2-p5-A")
    expected[(5, 2)] = (1008, b"T2-p5-B")
    expected[(6, 1)] = (1007, b"T2-p6-NEW")
    expected[(7, 1)] = (1009, b"T2-p7-NEW")

    return BuiltCase(
        name="integrated-torn-multipage", root=root, num_pages=num_pages,
        expected=expected, crash=crash_info,
        description="T2 刷 page5 时页头新/页体旧半写；T3 未提交但页已落盘",
        meta={"update_records": 8 + 3 + 2 + 4,
              "committed": ["T0", "T1", "T2"], "losers": ["T3"],
              "txn_ids": txn_ids})


def build_backup_restore(base_dir: str | Path) -> BuiltCase:
    """场景二：备份 → 备份后事务 → 半写崩溃 → 恢复备份数据 → 追放 WAL。"""
    base = _reset(base_dir)
    db_dir = base / "db"
    backup_dir = base / "backup"
    db_dir.mkdir(parents=True)
    num_pages = 6
    db = Database(db_dir, num_pages=num_pages)
    crash_info: dict | None = None
    try:
        t0 = db.begin()
        for p in range(num_pages):
            t0.set(p, 0, 3000 + p, f"bk-seed-p{p}".encode())
        t0.commit()

        # 一致性备份（数据文件快照 + 清单，记录 backup_lsn）
        db.backup(backup_dir)

        # 备份之后的已提交事务 T1
        t1 = db.begin()
        t1.set(0, 1, 3100, b"AFTER-BACKUP-p0")
        t1.set(1, 1, 3101, b"AFTER-BACKUP-p1")
        t1.commit()

        # 备份之后的已提交事务 T2，刷 page2 时半写掉电
        t2 = db.begin()
        t2.set(2, 1, 3200, b"POST-BACKUP-TORN-p2")
        t2.set(3, 1, 3201, b"POST-BACKUP-p3")
        db.arm_torn_page(2, "after_header")
        t2.commit()
    except PowerLoss as exc:
        crash_info = {"kind": exc.kind, "page": exc.page_id,
                      "phase": exc.phase, "detail": str(exc)}
    finally:
        db.abandon_after_crash()

    # 恢复备份：用备份的数据文件覆盖，WAL 原样保留
    restore_backup(db_dir, backup_dir)

    expected: dict[tuple[int, int], tuple[int, bytes]] = {
        (p, 0): (3000 + p, f"bk-seed-p{p}".encode()) for p in range(num_pages)}
    expected[(0, 1)] = (3100, b"AFTER-BACKUP-p0")
    expected[(1, 1)] = (3101, b"AFTER-BACKUP-p1")
    expected[(2, 1)] = (3200, b"POST-BACKUP-TORN-p2")
    expected[(3, 1)] = (3201, b"POST-BACKUP-p3")

    return BuiltCase(
        name="backup-restore-wal-catchup", root=db_dir, num_pages=num_pages,
        expected=expected, crash=crash_info, backup_dir=backup_dir,
        description="恢复备份快照后追放备份点之后的 WAL；备份内记录凭页版本跳过",
        meta={"backup_lsn_manifest": True})


def build_benchmark(root: str | Path) -> BuiltCase:
    """场景三：大容量重复更新工作负载 + 末尾半写页，用于 A/B I/O 对比。"""
    root = _reset(root)
    num_pages = 12
    db = Database(root, num_pages=num_pages)
    crash_info: dict | None = None
    n_txn = 10
    updates_per_txn = 24
    try:
        t0 = db.begin()
        for p in range(num_pages):
            t0.set(p, 0, 2000 + p, f"base-p{p}".encode())
        t0.commit()

        for ti in range(n_txn):
            txn = db.begin()
            for i in range(updates_per_txn):
                p = i % num_pages
                slot = 1 + i // num_pages          # 每轮扫全部页，slot1/slot2
                key = 5000 + ti * 100 + i
                val = f"t{ti}-u{i}-p{p}".encode()
                txn.set(p, slot, key, val)
            txn.commit()

        # 末尾一个只改 page0 的已提交事务，其页刷写制造 header/body 分裂
        tf = db.begin()
        tf.set(0, 15, 9999, b"FINAL-TORN-P0-VALUE")
        db.arm_torn_page(0, "after_header")
        tf.commit()
    except PowerLoss as exc:
        crash_info = {"kind": exc.kind, "page": exc.page_id,
                      "phase": exc.phase, "detail": str(exc)}
    finally:
        db.abandon_after_crash()

    expected: dict[tuple[int, int], tuple[int, bytes]] = {
        (p, 0): (2000 + p, f"base-p{p}".encode()) for p in range(num_pages)}
    for ti in range(n_txn):
        for i in range(updates_per_txn):
            p = i % num_pages
            slot = 1 + i // num_pages
            key = 5000 + ti * 100 + i
            val = f"t{ti}-u{i}-p{p}".encode()
            expected[(p, slot)] = (key, val)  # 同槽位后写覆盖，即最终值
    expected[(0, 15)] = (9999, b"FINAL-TORN-P0-VALUE")

    update_count = num_pages + n_txn * updates_per_txn + 1
    return BuiltCase(
        name="benchmark-full-vs-skip", root=root, num_pages=num_pages,
        expected=expected, crash=crash_info,
        description=f"{update_count} 条 UPDATE、{num_pages} 页、同页多次更新，末尾 page0 半写",
        meta={"update_records": update_count, "n_txn": n_txn + 2,
              "updates_per_txn": updates_per_txn})


def build_torn_commit_log(root: str | Path) -> BuiltCase:
    """场景四：COMMIT 帧写了一半掉电；该事务必须被判为失败者并回滚。"""
    root = _reset(root)
    num_pages = 4
    db = Database(root, num_pages=num_pages)
    crash_info: dict | None = None
    try:
        t0 = db.begin()
        for p in range(num_pages):
            t0.set(p, 0, 7000 + p, f"logseed-p{p}".encode())
        t0.commit()

        # T2：更新 page1 slot1，但 COMMIT 帧只写 25/29 字节（载荷残缺）
        t2 = db.begin()
        t2.set(1, 1, 7777, b"COMMIT-TEARED-EVIL")
        db.arm_torn_log_append(25)
        t2.commit()  # 在此抛 PowerLoss
    except PowerLoss as exc:
        crash_info = {"kind": exc.kind, "page": exc.page_id,
                      "phase": exc.phase, "detail": str(exc)}
    finally:
        db.abandon_after_crash()

    expected: dict[tuple[int, int], tuple[int, bytes]] = {
        (p, 0): (7000 + p, f"logseed-p{p}".encode()) for p in range(num_pages)}
    # page1 slot1 的 T2 更新随残缺 COMMIT 一起被否决 → 保持空槽
    return BuiltCase(
        name="torn-commit-log", root=root, num_pages=num_pages,
        expected=expected, crash=crash_info,
        description="COMMIT 记录半帧，扫描器截断日志尾，事务按未提交回滚",
        meta={"torn_log_prefix": 25})
