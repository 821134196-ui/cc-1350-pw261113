"""恢复流水线：校验 → 重放 → 修复记录 → 事务边界回滚。

智能恢复（:func:`recover_smart`）的跳过判据是**双重确认**，缺一不可：

1. 整页 CRC 校验通过 —— 证明页头（``page_lsn``/``page_id``）与页体
   来自同一次完整页映像，没有跨两次写入的半写混合；
2. ``page.page_lsn >= 该日志记录 LSN`` —— 证明该页版本已经包含这条更新。

任一条件不满足就重放该记录；CRC 失败的页不信任其页头版本，按页内日志
记录按 LSN 顺序整体重建，然后追加一条 ``REPAIR`` 修复记录（含损坏原因、
观测到的旧 page_lsn、重建到的 LSN、重放条数），再把修复后的页刷盘。

事务边界：扫描期从完整 COMMIT 记录得到已提交集合；没有 COMMIT/ABORT 的
事务为失败者，用 UPDATE 里的 before-image 逆序撤销，每条撤销先写
``UNDO``(CLR) 记录再改页（恢复本身可重入：再次恢复时已补偿的
``orig_lsn`` 不会重复撤销，UNDO 记录本身也走版本跳过）。

:func:`recover_full` 是对照基线：不做 CRC 门槛、不做版本跳过、不用页缓存，
每条 UPDATE 都“读一页 → 改 → 写一页”，即教科书式全量重放的页 I/O 模型。
"""
from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from .disk import IOStats, SimulatedDisk
from .page import PAGE_SIZE, Page, read_header_lsn
from .wal import (
    ScanResult, WalLog, scan_wal,
    KIND_BEGIN, KIND_UPDATE, KIND_COMMIT, KIND_ABORT, KIND_UNDO, KIND_REPAIR,
    KIND_NAMES,
    unpack_update, unpack_commit, unpack_abort, unpack_undo,
    pack_undo, pack_repair,
    REPAIR_CRC_MISMATCH, REPAIR_BAD_MAGIC, REPAIR_BAD_HEADER,
    REPAIR_PAGE_ID_MISMATCH,
)


@dataclass
class DataRec:
    """作用于某个页槽位的一条数据记录（UPDATE 或 UNDO/CLR）。"""
    lsn: int
    kind: int
    page: int
    slot: int
    key: int
    value: bytes
    txn: int = 0
    orig_lsn: int = 0


@dataclass
class RepairInfo:
    page: int
    reason: str
    observed_lsn: int
    rebuilt_lsn: int
    replayed: int
    repair_lsn: int

    def as_dict(self) -> dict:
        return {"page": self.page, "reason": self.reason,
                "observed_lsn": self.observed_lsn,
                "rebuilt_lsn": self.rebuilt_lsn,
                "replayed": self.replayed, "repair_lsn": self.repair_lsn}


@dataclass
class RecoveryReport:
    strategy: str
    ok: bool = True
    error: str = ""
    elapsed_ms: float = 0.0
    # 日志扫描/校验
    records_scanned: int = 0
    valid_log_bytes: int = 0
    log_file_size: int = 0
    torn_tail: dict | None = None
    max_lsn: int = 0
    # 重放决策
    pages_touched: int = 0
    data_records: int = 0
    records_applied: int = 0
    records_skipped: int = 0
    crc_bad_pages: list[int] = field(default_factory=list)
    repairs: list[RepairInfo] = field(default_factory=list)
    # 事务边界
    committed_txns: list[int] = field(default_factory=list)
    aborted_txns: list[int] = field(default_factory=list)
    loser_txns: list[int] = field(default_factory=list)
    undone_updates: int = 0
    undo_records_logged: int = 0
    new_log_records: int = 0
    # I/O（来自 IOStats）
    page_reads: int = 0
    page_writes: int = 0
    stats: dict = field(default_factory=dict)
    trace: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        d = dict(self.__dict__)
        d["repairs"] = [r.as_dict() for r in self.repairs]
        return d


def _reason_code(reason: str) -> int:
    return {
        "crc-mismatch": REPAIR_CRC_MISMATCH,
        "bad-magic": REPAIR_BAD_MAGIC,
        "bad-header": REPAIR_BAD_HEADER,
    }.get(reason, REPAIR_PAGE_ID_MISMATCH)


def _analyze(scan: ScanResult, trace: list[str] | None):
    """把扫描结果拆成：提交/中止集合、已补偿 LSN、UPDATE 索引、按页数据记录。"""
    committed: set[int] = set()
    aborted: set[int] = set()
    compensated_orig: set[int] = set()
    updates: dict[int, object] = {}
    by_page: dict[int, list[DataRec]] = defaultdict(list)

    for rec in scan.records:
        if rec.kind == KIND_COMMIT:
            tid = unpack_commit(rec.payload)
            committed.add(tid)
            if trace is not None:
                trace.append(f"  SCAN lsn={rec.lsn:<4} COMMIT  txn={tid} → 事务提交边界成立")
        elif rec.kind == KIND_ABORT:
            tid = unpack_abort(rec.payload)
            aborted.add(tid)
            if trace is not None:
                trace.append(f"  SCAN lsn={rec.lsn:<4} ABORT   txn={tid} → 已干净中止")
        elif rec.kind == KIND_UPDATE:
            u = unpack_update(rec.payload)
            updates[rec.lsn] = u
            by_page[u.page].append(DataRec(
                lsn=rec.lsn, kind=rec.kind, page=u.page, slot=u.slot,
                key=u.key, value=u.new, txn=u.txn))
        elif rec.kind == KIND_UNDO:
            u = unpack_undo(rec.payload)
            compensated_orig.add(u.orig_lsn)
            by_page[u.page].append(DataRec(
                lsn=rec.lsn, kind=rec.kind, page=u.page, slot=u.slot,
                key=u.key, value=u.value, txn=u.txn, orig_lsn=u.orig_lsn))
        # BEGIN / REPAIR 不产生页数据动作

    loser_txns = sorted({u.txn for u in updates.values()}
                        - committed - aborted)
    return committed, aborted, compensated_orig, updates, by_page, loser_txns


def _apply_data(page: Page, d: DataRec) -> None:
    page.set_slot(d.slot, d.key, d.value)
    page.page_lsn = d.lsn


def recover_smart(root: str | Path, num_pages: int,
                  stats: IOStats | None = None,
                  trace: list[str] | None = None,
                  do_undo: bool = True,
                  page_size: int = PAGE_SIZE) -> RecoveryReport:
    """校验 + 版本确认跳过 + 重放 + 修复记录 + 失败者撤销的完整恢复。"""
    started = time.perf_counter()
    root = Path(root)
    stats = stats or IOStats()
    rep = RecoveryReport(strategy="smart-version-skip")

    if trace is not None:
        trace.append(f"[RECOVER] 目录 {root} 开始智能恢复（CRC + 页版本双重确认）")

    # 阶段 1：校验并扫描 WAL（残缺尾在此截断）
    scan = scan_wal(root / "wal.log", stats)
    rep.records_scanned = len(scan.records)
    rep.valid_log_bytes = scan.valid_bytes
    rep.log_file_size = scan.file_size
    rep.max_lsn = scan.max_lsn
    if scan.torn is not None:
        rep.torn_tail = scan.torn.as_dict()
        if trace is not None:
            t = scan.torn
            trace.append(f"[CHECK-WAL] 日志尾部残缺/损坏 @offset={t.offset} "
                         f"原因={t.reason}（可用 {t.available}B / 需要 {t.needed}B）"
                         f"→ 有效前缀 {len(scan.records)} 条记录，残缺记录丢弃")
    elif trace is not None:
        trace.append(f"[CHECK-WAL] WAL 全部 {len(scan.records)} 条记录 CRC 校验通过"
                     f"（{scan.valid_bytes}B），最大 LSN={scan.max_lsn}")

    committed, aborted, compensated, updates, by_page, losers = _analyze(scan, trace)
    rep.committed_txns = sorted(committed)
    rep.aborted_txns = sorted(aborted)
    rep.loser_txns = losers
    rep.pages_touched = len(by_page)
    rep.data_records = sum(len(v) for v in by_page.values())
    if trace is not None:
        trace.append(f"[ANALYZE] 已提交事务={sorted(committed)} "
                     f"已中止={sorted(aborted)} 待回滚失败者={losers} "
                     f"已补偿 orig_lsn={sorted(compensated)}")

    disk = SimulatedDisk(root / "data.bin", page_size, stats)
    wal = WalLog(root / "wal.log", next_lsn=scan.max_lsn + 1, stats=stats)
    cache: dict[int, Page] = {}
    try:
        # 阶段 2：按页重放。每页只读一次；CRC 是跳过的前置闸门。
        for pid in sorted(by_page):
            raw = disk.read_page(pid)
            page = Page(pid, raw)
            cache[pid] = page
            ok, reason = page.verify()
            header_lsn = read_header_lsn(raw)
            recs = sorted(by_page[pid], key=lambda d: d.lsn)

            if trace is not None:
                trace.append(
                    f"[CHECK-PAGE] page={pid:<2} 读入 {len(raw)}B "
                    f"header.page_lsn={header_lsn:<4} CRC={'OK' if ok else 'FAIL:' + reason}")

            if not ok:
                # 半写/损坏页：页头版本不可信，不能按 page_lsn 跳过。
                # 按该页全部数据记录 LSN 顺序重建（逻辑 after/before 映像幂等）。
                rep.crc_bad_pages.append(pid)
                for d in recs:
                    _apply_data(page, d)
                    rep.records_applied += 1
                    if trace is not None:
                        trace.append(
                            f"  [REDO] page={pid} lsn={d.lsn:<4} "
                            f"{KIND_NAMES.get(d.kind, d.kind):<10} slot={d.slot} "
                            f"→ CRC 失败，强制重放并重建槽位")
                rebuilt_lsn = recs[-1].lsn if recs else header_lsn
                reason_code = _reason_code(reason)
                repair_lsn = wal.append(
                    KIND_REPAIR,
                    pack_repair(pid, reason_code, header_lsn, rebuilt_lsn, len(recs)))
                rep.new_log_records += 1
                info = RepairInfo(pid, reason, header_lsn, rebuilt_lsn,
                                  len(recs), repair_lsn)
                rep.repairs.append(info)
                page.dirty = True
                if trace is not None:
                    trace.append(
                        f"  [REPAIR] page={pid} 重建完成至 lsn={rebuilt_lsn}，"
                        f"追加修复记录 REPAIR lsn={repair_lsn} "
                        f"reason={reason} replayed={len(recs)} → 随后整页重写")
                continue

            # CRC 有效：页头与页体是同一完整映像，才允许用版本号跳过。
            for d in recs:
                if page.page_lsn >= d.lsn:
                    rep.records_skipped += 1
                    if trace is not None:
                        trace.append(
                            f"  [SKIP] page={pid} lsn={d.lsn:<4} "
                            f"{KIND_NAMES.get(d.kind, d.kind):<10} "
                            f"page_lsn={page.page_lsn} 且 CRC 有效 → 页已包含该更新")
                else:
                    _apply_data(page, d)
                    page.dirty = True
                    rep.records_applied += 1
                    if trace is not None:
                        trace.append(
                            f"  [REDO] page={pid} lsn={d.lsn:<4} "
                            f"{KIND_NAMES.get(d.kind, d.kind):<10} slot={d.slot} "
                            f"page_lsn={page.page_lsn} < lsn → 应用，页版本推进到 {d.lsn}")

        # 阶段 3：撤销未提交事务（事务边界修复）。
        if do_undo:
            for tid in losers:
                ups = [(lsn, u) for lsn, u in updates.items()
                       if u.txn == tid and lsn not in compensated]
                ups.sort(key=lambda x: x[0], reverse=True)
                if trace is not None:
                    trace.append(f"[UNDO] 回滚失败事务 txn={tid}，{len(ups)} 条 UPDATE 逆序补偿")
                for orig_lsn, u in ups:
                    page = cache[u.page]
                    undo_lsn = wal.append(
                        KIND_UNDO,
                        pack_undo(tid, orig_lsn, u.page, u.slot, u.old_key, u.old))
                    rep.new_log_records += 1
                    rep.undo_records_logged += 1
                    _apply_data(page, DataRec(
                        lsn=undo_lsn, kind=KIND_UNDO, page=u.page, slot=u.slot,
                        key=u.old_key, value=u.old, txn=tid, orig_lsn=orig_lsn))
                    page.dirty = True
                    rep.undone_updates += 1
                    if trace is not None:
                        trace.append(
                            f"  [UNDO] txn={tid} 补偿 orig_lsn={orig_lsn} "
                            f"page={u.page} slot={u.slot} 恢复旧槽 "
                            f"key={u.old_key} value={u.old!r}；"
                            f"UNDO 记录 lsn={undo_lsn} 先落日志")

        # 阶段 4：每个被修改的页只整页写回一次（CRC 重新密封）。
        for pid, page in cache.items():
            if page.dirty:
                disk.write_page(pid, page)
                rep.page_writes += 1
                if trace is not None:
                    trace.append(f"[FLUSH] page={pid} 修复后整页写回（新 CRC/page_lsn={page.page_lsn}）")
    except Exception as exc:  # 恢复失败也要把报告带回去
        rep.ok = False
        rep.error = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        wal.close()
        disk.close()

    rep.page_reads = stats.page_reads
    # page_writes 以报告内计数为准（stats 同值）
    rep.stats = stats.as_dict()
    rep.elapsed_ms = (time.perf_counter() - started) * 1000
    if trace is not None:
        trace.append(
            f"[RECOVER-DONE] 扫描 {rep.records_scanned} 条；重放应用 {rep.records_applied}，"
            f"版本跳过 {rep.records_skipped}；CRC 坏页 {rep.crc_bad_pages}；"
            f"修复记录 {len(rep.repairs)}；撤销 {rep.undone_updates}；"
            f"页读 {rep.page_reads} / 页写 {rep.page_writes}；{rep.elapsed_ms:.2f}ms")
    return rep


def recover_full(root: str | Path, num_pages: int,
                 stats: IOStats | None = None,
                 do_undo: bool = False,
                 page_size: int = PAGE_SIZE,
                 trace: list[str] | None = None) -> RecoveryReport:
    """朴素全量重放基线：每条 UPDATE 一次页读 + 一次页写，无跳过。

    ``do_undo=True`` 时在全量重放后执行与智能恢复相同的失败者撤销
    （每条撤销同样读-改-写）；基准对比使用全提交工作负载，故默认不撤销。
    """
    started = time.perf_counter()
    root = Path(root)
    stats = stats or IOStats()
    rep = RecoveryReport(strategy="full-replay")

    scan = scan_wal(root / "wal.log", stats)
    rep.records_scanned = len(scan.records)
    rep.valid_log_bytes = scan.valid_bytes
    rep.log_file_size = scan.file_size
    rep.max_lsn = scan.max_lsn
    if scan.torn is not None:
        rep.torn_tail = scan.torn.as_dict()

    committed, aborted, compensated, updates, by_page, losers = _analyze(scan, trace)
    rep.committed_txns = sorted(committed)
    rep.aborted_txns = sorted(aborted)
    rep.loser_txns = losers

    disk = SimulatedDisk(root / "data.bin", page_size, stats)
    wal = WalLog(root / "wal.log", next_lsn=scan.max_lsn + 1, stats=stats)
    try:
        if trace is not None:
            trace.append(f"[FULL] 全量重放：按 LSN 顺序逐条 UPDATE，每条都读页→改→写页")
        for rec in scan.records:
            if rec.kind != KIND_UPDATE:
                continue
            u = unpack_update(rec.payload)
            raw = disk.read_page(u.page)
            page = Page(u.page, raw)
            _apply_data(page, DataRec(
                lsn=rec.lsn, kind=rec.kind, page=u.page, slot=u.slot,
                key=u.key, value=u.new, txn=u.txn))
            disk.write_page(u.page, page)
            rep.records_applied += 1
            if trace is not None:
                trace.append(
                    f"  [FULL-REDO] lsn={rec.lsn:<4} page={u.page} slot={u.slot} "
                    f"→ 读页+写页（累计页读 {stats.page_reads}，页写 {stats.page_writes}）")

        if do_undo:
            for tid in losers:
                ups = [(lsn, u) for lsn, u in updates.items()
                       if u.txn == tid and lsn not in compensated]
                ups.sort(key=lambda x: x[0], reverse=True)
                for orig_lsn, u in ups:
                    undo_lsn = wal.append(
                        KIND_UNDO,
                        pack_undo(tid, orig_lsn, u.page, u.slot, u.old_key, u.old))
                    rep.new_log_records += 1
                    rep.undo_records_logged += 1
                    raw = disk.read_page(u.page)
                    page = Page(u.page, raw)
                    page.set_slot(u.slot, u.old_key, u.old)
                    page.page_lsn = undo_lsn
                    disk.write_page(u.page, page)
                    rep.undone_updates += 1
    finally:
        wal.close()
        disk.close()

    rep.page_reads = stats.page_reads
    rep.page_writes = stats.page_writes
    rep.stats = stats.as_dict()
    rep.elapsed_ms = (time.perf_counter() - started) * 1000
    if trace is not None:
        trace.append(
            f"[FULL-DONE] 重放 {rep.records_applied} 条；页读 {rep.page_reads} / "
            f"页写 {rep.page_writes}；{rep.elapsed_ms:.2f}ms")
    return rep
