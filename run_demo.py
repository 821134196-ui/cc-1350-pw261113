#!/usr/bin/env python3
"""页式存储 + WAL 恢复原型 —— 端到端演示与基准对比。

运行：``python3 run_demo.py``
产物：``artifacts/demo_output.txt``（完整运行日志）、``artifacts/metrics.json``（指标）。

演示链路：
  构造崩溃镜像（半写页 / 半条 COMMIT / 未提交刷盘页 / 备份恢复）
    → 校验 WAL 帧 CRC、截断残缺尾
    → 事务分析（COMMIT 边界）
    → 按页 CRC + page_lsn 双重确认决定跳过或重放
    → 损坏页重建并追加 REPAIR 修复记录
    → 失败者按 before-image 逆序撤销并写 UNDO/CLR
    → 统一刷页
    → 状态核对 + 重复恢复幂等 + 全量重放 I/O 对比
"""
from __future__ import annotations

import json
import shutil
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from pagedstore import (  # noqa: E402
    IOStats,
    build_integrated_crash,
    build_backup_restore,
    build_benchmark,
    build_torn_commit_log,
    compare_expected,
    read_disk_state,
    recover_smart,
    recover_full,
)
from pagedstore.page import PAGE_SIZE  # noqa: E402

ART = ROOT / "artifacts" / "demo"


class Reporter:
    def __init__(self) -> None:
        self.lines: list[str] = []
        self.checks: list[tuple[str, bool, str]] = []

    def emit(self, text: str = "") -> None:
        print(text)
        self.lines.append(text)

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append((name, bool(ok), detail))
        self.emit(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" —— {detail}" if detail else ""))
        return bool(ok)

    def section(self, title: str) -> None:
        self.emit()
        self.emit("=" * 78)
        self.emit(title)
        self.emit("=" * 78)


def fmt_bytes(n: int) -> str:
    if n >= 1024:
        return f"{n / 1024:.1f} KiB ({n} B)"
    return f"{n} B"


def state_problems(case) -> list[str]:
    state, _headers = read_disk_state(case.root, case.num_pages)
    return compare_expected(state, case.expected)


def main() -> int:
    rep = Reporter()
    rep.emit("页式存储原型：备份恢复后的 WAL 追放、半写页校验/重放/修复、事务边界核对")
    rep.emit(f"PAGE_SIZE={PAGE_SIZE}B  纯标准库实现  时间={time.strftime('%Y-%m-%d %H:%M:%S')}")
    all_ok = True
    metrics: dict = {"page_size": PAGE_SIZE, "scenarios": {}}

    # ------------------------------------------------------------------
    # 场景一：断电半写页 + 多页事务 + 未提交 steal 页 + 重复重放
    # ------------------------------------------------------------------
    rep.section("场景 1/4  断电留下半写页（页头新/页体旧）+ 多页事务 + 重复重放")
    case1 = build_integrated_crash(ART / "integrated")
    rep.emit(f"崩溃注入：{case1.crash['kind']} page={case1.crash['page']} "
             f"phase={case1.crash['phase']}")
    rep.emit(f"工作负载：{case1.meta['update_records']} 条 UPDATE；"
             f"已提交 {case1.meta['committed']}；失败者 {case1.meta['losers']}（其页已被检查点刷盘）")

    trace1: list[str] = []
    stats1 = IOStats()
    r1 = recover_smart(case1.root, case1.num_pages, stats=stats1, trace=trace1)
    rep.emit("-" * 78)
    for line in trace1:
        rep.emit(line)
    rep.emit("-" * 78)
    rep.emit(f"首次恢复报告：扫描 {r1.records_scanned} 条日志；重放应用 {r1.records_applied}，"
             f"版本+CRC 跳过 {r1.records_skipped}；CRC 坏页 {r1.crc_bad_pages}；"
             f"REPAIR 记录 {len(r1.repairs)} 条；回滚失败者 {r1.loser_txns} "
             f"共 {r1.undone_updates} 条；页读 {r1.page_reads} / 页写 {r1.page_writes}；"
             f"耗时 {r1.elapsed_ms:.2f} ms")
    for info in r1.repairs:
        rep.emit(f"  修复记录详情：{info.as_dict()}")

    probs1 = state_problems(case1)
    all_ok &= rep.check("恢复后逻辑状态 == 期望（T1/T2 完整、T3 全部撤销、半写 page5 重建）",
                        not probs1, "; ".join(probs1) if probs1 else
                        f"{len(case1.expected)} 个期望槽位全部一致")
    all_ok &= rep.check("半写页 page5 被 CRC 拦截并修复（未被 page_lsn 误跳过）",
                        r1.crc_bad_pages == [5] and len(r1.repairs) == 1
                        and r1.repairs[0].reason == "crc-mismatch")
    ids = case1.meta["txn_ids"]
    all_ok &= rep.check(
        "事务边界：COMMIT 集合与 begin 顺序一致，未提交的 steal 事务被回滚",
        set(r1.committed_txns) == {ids["init_seed"], ids["committed_3page_a"],
                                   ids["committed_torn_flush"]}
        and r1.loser_txns == [ids["loser_steal_2page"]],
        f"committed={r1.committed_txns} loser={r1.loser_txns} "
        f"(场景角色 id 映射 {ids})")

    # 第二次恢复（重复重放）：同一目录再来一遍
    trace1b: list[str] = []
    r1b = recover_smart(case1.root, case1.num_pages, stats=IOStats(), trace=trace1b)
    probs1b = state_problems(case1)
    all_ok &= rep.check("重复恢复幂等：状态不变", not probs1b)
    all_ok &= rep.check("第二次恢复零重放/零修复/零新日志/零页写（全部凭页版本跳过）",
                        r1b.records_applied == 0 and r1b.repairs == []
                        and r1b.new_log_records == 0 and r1b.page_writes == 0
                        and r1b.records_skipped == r1b.data_records,
                        f"跳过 {r1b.records_skipped}/{r1b.data_records}，"
                        f"页读 {r1b.page_reads}、页写 {r1b.page_writes}")
    metrics["scenarios"]["integrated"] = {
        "first": r1.as_dict(), "second": r1b.as_dict(),
        "state_matches": not probs1 and not probs1b}

    # ------------------------------------------------------------------
    # 场景二：备份恢复后追放 WAL
    # ------------------------------------------------------------------
    rep.section("场景 2/4  备份 → 备份后事务 → 崩溃 → 恢复备份数据 → 追放 WAL")
    case2 = build_backup_restore(ART / "backup_case")
    rep.emit(f"崩溃注入：{case2.crash['kind']} page={case2.crash['page']} phase={case2.crash['phase']}")
    rep.emit("已用备份清单中的 backup_lsn 定位备份点；恢复的是 backup_data.bin，wal.log 保留。")
    trace2: list[str] = []
    r2 = recover_smart(case2.root, case2.num_pages, stats=IOStats(), trace=trace2)
    for line in trace2:
        rep.emit(line)
    probs2 = state_problems(case2)
    all_ok &= rep.check("备份恢复 + WAL 追放后状态 == 备份点 + 备份后已提交事务",
                        not probs2, "; ".join(probs2) if probs2 else
                        f"{len(case2.expected)} 个期望槽位全部一致")
    all_ok &= rep.check("备份点内的 6 条 T0 更新凭恢复页的 page_lsn+CRC 跳过，只重放备份后 4 条",
                        r2.records_skipped == 6 and r2.records_applied == 4
                        and r2.page_writes == 4,
                        f"跳过 {r2.records_skipped}，应用 {r2.records_applied}，页写 {r2.page_writes}")
    metrics["scenarios"]["backup_restore"] = r2.as_dict()

    # ------------------------------------------------------------------
    # 场景三：半条 COMMIT 日志
    # ------------------------------------------------------------------
    rep.section("场景 3/4  日志半帧：COMMIT 只写 25/29 字节即掉电")
    case4 = build_torn_commit_log(ART / "torn_commit")
    rep.emit(f"崩溃注入：{case4.crash['kind']}（{case4.crash['detail']}）")
    trace4: list[str] = []
    r4 = recover_smart(case4.root, case4.num_pages, stats=IOStats(), trace=trace4)
    for line in trace4:
        rep.emit(line)
    probs4 = state_problems(case4)
    all_ok &= rep.check("扫描器截断残缺 COMMIT 尾并报告 torn_tail",
                        r4.torn_tail is not None and r4.torn_tail["reason"] == "truncated-payload",
                        str(r4.torn_tail))
    all_ok &= rep.check("半条 COMMIT 的 T2 被裁定为失败者并撤销，事务边界正确",
                        not probs4 and r4.loser_txns == [2] and r4.undone_updates == 1,
                        f"losers={r4.loser_txns} undo={r4.undone_updates}")
    metrics["scenarios"]["torn_commit_log"] = r4.as_dict()

    # ------------------------------------------------------------------
    # 场景四：全量重放 vs 确认页版本后跳过 —— 同一崩溃镜像的两份拷贝
    # ------------------------------------------------------------------
    rep.section("场景 4/4  基准对比：全量重放 vs 确认页版本后跳过（同一崩溃镜像）")
    case3 = build_benchmark(ART / "bench")
    rep.emit(f"工作负载：{case3.meta['update_records']} 条 UPDATE / {case3.num_pages} 页 / "
             f"12 个事务；同页被重复更新；末尾 page0 半写（CRC 必失败）。")
    full_dir = ART / "bench_full_copy"
    smart_dir = ART / "bench_smart_copy"
    shutil.rmtree(full_dir, ignore_errors=True)
    shutil.rmtree(smart_dir, ignore_errors=True)
    shutil.copytree(case3.root, full_dir)
    shutil.copytree(case3.root, smart_dir)

    stats_f = IOStats()
    rf = recover_full(full_dir, case3.num_pages, stats=stats_f)
    state_f, _ = read_disk_state(full_dir, case3.num_pages)
    probs_f = compare_expected(state_f, case3.expected)

    stats_s = IOStats()
    rs = recover_smart(smart_dir, case3.num_pages, stats=stats_s)
    state_s, _ = read_disk_state(smart_dir, case3.num_pages)
    probs_s = compare_expected(state_s, case3.expected)

    # 智能恢复后的目录再恢复一次
    rs2 = recover_smart(smart_dir, case3.num_pages, stats=IOStats())
    state_s2, _ = read_disk_state(smart_dir, case3.num_pages)
    probs_s2 = compare_expected(state_s2, case3.expected)

    rep.emit()
    rep.emit("同一崩溃镜像（253 条 UPDATE；page0 半写）上两种恢复策略的页 I/O：")
    header = (f"{'策略':<28}{'页读':>8}{'页写':>8}{'逻辑读字节':>14}{'逻辑写字节':>14}"
              f"{'应用/跳过':>16}{'修复页':>8}")
    rep.emit(header)
    rep.emit("-" * len(header))
    rep.emit(f"{'全量重放(逐条RMW)':<26}{rf.page_reads:>8}{rf.page_writes:>8}"
             f"{rf.page_reads * PAGE_SIZE:>14}{rf.page_writes * PAGE_SIZE:>14}"
             f"{rf.records_applied:>8}/{'—':<7}{0:>8}")
    rep.emit(f"{'版本确认跳过(首次)':<26}{rs.page_reads:>8}{rs.page_writes:>8}"
             f"{rs.page_reads * PAGE_SIZE:>14}{rs.page_writes * PAGE_SIZE:>14}"
             f"{rs.records_applied:>8}/{rs.records_skipped:<7}{len(rs.repairs):>8}")
    rep.emit(f"{'版本确认跳过(再次恢复)':<25}{rs2.page_reads:>8}{rs2.page_writes:>8}"
             f"{rs2.page_reads * PAGE_SIZE:>14}{rs2.page_writes * PAGE_SIZE:>14}"
             f"{rs2.records_applied:>8}/{rs2.records_skipped:<7}{len(rs2.repairs):>8}")

    read_save = rf.page_reads - rs.page_reads
    write_save = rf.page_writes - rs.page_writes
    read_pct = read_save / rf.page_reads * 100
    write_pct = write_save / rf.page_writes * 100
    rep.emit()
    rep.emit(f"节省（首次智能恢复 vs 全量重放）：页读 {rf.page_reads} → {rs.page_reads}"
             f"（-{read_save}，-{read_pct:.1f}%）；"
             f"页写 {rf.page_writes} → {rs.page_writes}（-{write_save}，-{write_pct:.1f}%）。")
    rep.emit(f"说明：智能路径每页只读 1 次（{rs.page_reads} 页 = 全部被日志触及的页），"
             f"且只有 CRC 失败的 page0 被整体重建后写回 1 次；其余 {rs.records_skipped} 条记录"
             f"因『CRC 有效且 page_lsn ≥ 记录 LSN』被跳过。")
    rep.emit(f"日志侧字节：全量扫描读 WAL {stats_f.log_bytes_read} B；"
             f"智能扫描读 {stats_s.log_bytes_read} B、追加 REPAIR 等 {stats_s.log_bytes_written} B。")

    all_ok &= rep.check("全量重放结果正确", not probs_f,
                        "; ".join(probs_f) if probs_f else f"{len(case3.expected)} 槽位一致")
    all_ok &= rep.check("版本跳过恢复结果正确（含半写 page0 重建）", not probs_s,
                        "; ".join(probs_s) if probs_s else f"{len(case3.expected)} 槽位一致")
    all_ok &= rep.check("智能二次恢复结果仍正确且零页写",
                        not probs_s2 and rs2.page_writes == 0,
                        f"skip={rs2.records_skipped} W={rs2.page_writes}")
    all_ok &= rep.check("跳过策略确实显著减少页读/页写",
                        rs.page_reads < rf.page_reads * 0.2 and rs.page_writes < rf.page_writes * 0.1,
                        f"读减少 {read_pct:.1f}%，写减少 {write_pct:.1f}%")

    metrics["scenarios"]["benchmark"] = {
        "update_records": case3.meta["update_records"],
        "full": {"report": rf.as_dict(), "state_matches": not probs_f},
        "smart_first": {"report": rs.as_dict(), "state_matches": not probs_s},
        "smart_second": {"report": rs2.as_dict(), "state_matches": not probs_s2},
        "savings": {"page_reads_saved": read_save, "page_writes_saved": write_save,
                    "read_reduction_pct": round(read_pct, 2),
                    "write_reduction_pct": round(write_pct, 2)},
    }

    # ------------------------------------------------------------------
    # 总结
    # ------------------------------------------------------------------
    rep.section("总结")
    passed = sum(1 for _, ok, _ in rep.checks if ok)
    rep.emit(f"断言 {passed}/{len(rep.checks)} 通过。")
    rep.emit("核心机制串联：WAL 帧 CRC 校验截断残缺尾 → COMMIT 裁定事务边界 →")
    rep.emit("按页读入并做整页 CRC（绑定页头 page_lsn 与页体）→ 双重确认才跳过 →")
    rep.emit("CRC 失败页按 LSN 顺序重放重建并追加 REPAIR 修复记录 → 失败者 UNDO/CLR 逆序回滚 →")
    rep.emit("脏页整页密封写回；恢复可重复执行且第二次零页写。")
    if not all_ok:
        rep.emit("存在失败断言！")

    ART.mkdir(parents=True, exist_ok=True)
    (ART / "demo_output.txt").write_text("\n".join(rep.lines) + "\n", encoding="utf-8")
    (ART / "metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2,
                                                 default=str), encoding="utf-8")
    print(f"\n产物已写入：{ART / 'demo_output.txt'}")
    print(f"指标已写入：{ART / 'metrics.json'}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
