"""页式存储 + WAL 恢复原型的测试套件（纯标准库 unittest）。

运行：
    python3 -m unittest discover -s tests -v
或：
    python3 tests/test_recovery.py
"""
from __future__ import annotations

import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pagedstore import IOStats  # noqa: E402
from pagedstore.page import (  # noqa: E402
    Page,
    PAGE_SIZE, HEADER_SIZE, read_header_lsn,
)
from pagedstore.wal import (  # noqa: E402
    WalLog, scan_wal, build_frame,
    KIND_UPDATE, KIND_COMMIT, pack_update, pack_commit,
)
from pagedstore.disk import SimulatedDisk  # noqa: E402
from pagedstore.engine import Database, read_disk_state  # noqa: E402
from pagedstore.recovery import recover_smart, recover_full  # noqa: E402
from pagedstore.scenarios import (  # noqa: E402
    build_integrated_crash, build_backup_restore, build_benchmark,
    build_torn_commit_log, compare_expected,
)
from pagedstore.fault import PowerLoss  # noqa: E402


class PageFormatTests(unittest.TestCase):
    def test_fresh_page_verifies_and_slot_roundtrip(self):
        p = Page(7)
        p.seal()  # 落盘前由 to_bytes(seal=True) 完成；显式密封后应通过
        self.assertTrue(p.verify()[0])
        p.set_slot(3, 42, b"hello-page")
        p.page_lsn = 123
        raw = p.to_bytes()
        p2 = Page(7, raw)
        ok, reason = p2.verify()
        self.assertTrue(ok, reason)
        self.assertEqual(p2.page_lsn, 123)
        self.assertEqual(p2.get_slot(3), (42, b"hello-page"))

    def test_body_corruption_breaks_crc(self):
        p = Page(0)
        p.set_slot(1, 1, b"abc")
        raw = bytearray(p.to_bytes())
        raw[HEADER_SIZE + 10] ^= 0xFF  # 翻转页体一个字节
        p2 = Page(0, bytes(raw))
        ok, reason = p2.verify()
        self.assertFalse(ok)
        self.assertEqual(reason, "crc-mismatch")

    def test_header_lsn_corruption_breaks_crc(self):
        p = Page(0)
        p.page_lsn = 5
        raw = bytearray(p.to_bytes())
        raw[12] ^= 0x01  # 改 page_lsn 低字节但不重算 CRC
        p2 = Page(0, bytes(raw))
        ok, reason = p2.verify()
        self.assertFalse(ok)
        self.assertEqual(reason, "crc-mismatch")

    def test_naive_lsn_skip_is_fooled_by_split_header_body(self):
        """核心反例：新页头（高 page_lsn + 新 CRC）+ 旧页体。

        只按页号/日志号比较的朴素跳过谓词 ``page_lsn >= rec_lsn`` 会判定
        “已包含更新”；但整页 CRC 失败，证明页头与内容不是同一次完整映像，
        必须强制重放。
        """
        old = Page(2)
        old.set_slot(1, 100, b"OLD-VALUE")
        old.page_lsn = 10
        old_bytes = old.to_bytes()

        new = Page(2)
        new.set_slot(1, 100, b"NEW-VALUE-THAT-MUST-BE-REDONE")
        new.page_lsn = 99
        new_bytes = new.to_bytes()  # seal：CRC 是按“新页体”算的

        # 模拟 after_header 故障：新页头段落盘，页体段仍是旧映像
        mixed = new_bytes[:HEADER_SIZE] + old_bytes[HEADER_SIZE:]
        mixed_page = Page(2, mixed)

        ok, reason = mixed_page.verify()
        self.assertFalse(ok, "混合页必须 CRC 失败")
        self.assertEqual(reason, "crc-mismatch")
        # 页头声称的版本很新——朴素 LSN 比较恰好会错误跳过 lsn=99 的记录
        self.assertEqual(read_header_lsn(mixed), 99)
        naive_skip = mixed_page.page_lsn >= 99
        self.assertTrue(naive_skip, "这正是朴素判据会踩中的陷阱")
        # 正确判据：CRC 通过 且 版本足够，才允许跳过
        safe_skip = ok and mixed_page.page_lsn >= 99
        self.assertFalse(safe_skip)


class WalScanTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pg-wal-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.log = self.tmp / "wal.log"

    def test_append_and_scan_roundtrip(self):
        w = WalLog(self.log, next_lsn=1)
        l1 = w.append(KIND_UPDATE, pack_update(1, 0, 0, 1, 0, b"", b"a"))
        l2 = w.append(KIND_COMMIT, pack_commit(1))
        w.close()
        self.assertEqual((l1, l2), (1, 2))
        scan = scan_wal(self.log)
        self.assertEqual(len(scan.records), 2)
        self.assertIsNone(scan.torn)
        self.assertEqual(scan.max_lsn, 2)
        self.assertEqual(scan.valid_bytes, self.log.stat().st_size)

    def test_truncated_tail_is_reported_and_prefix_kept(self):
        w = WalLog(self.log, next_lsn=1)
        w.append(KIND_COMMIT, pack_commit(1))
        w.close()
        with open(self.log, "ab") as f:
            f.write(b"\x01\x02\x03" * 4)  # 半条残帧
        scan = scan_wal(self.log)
        self.assertEqual(len(scan.records), 1)
        self.assertIsNotNone(scan.torn)
        self.assertIn("truncated", scan.torn.reason)

    def test_crc_corruption_stops_scan(self):
        w = WalLog(self.log, next_lsn=1)
        w.append(KIND_COMMIT, pack_commit(1))
        w.close()
        raw = bytearray(self.log.read_bytes())
        raw[-1] ^= 0xFF
        self.log.write_bytes(bytes(raw))
        scan = scan_wal(self.log)
        self.assertEqual(len(scan.records), 0)
        self.assertIsNotNone(scan.torn)
        self.assertEqual(scan.torn.reason, "crc-mismatch")


class IntegratedScenarioTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="pg-integ-"))
        self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
        self.case = build_integrated_crash(self.tmp / "case")

    def test_crash_artifact_has_torn_page(self):
        self.assertIsNotNone(self.case.crash)
        self.assertEqual(self.case.crash["page"], 5)
        self.assertEqual(self.case.crash["phase"], "after_header")
        state, headers = read_disk_state(self.case.root, self.case.num_pages)
        h5 = next(h for h in headers if h["page"] == 5)
        self.assertFalse(h5["crc_ok"], "崩溃镜像中 page5 应当校验失败")

    def test_smart_recovery_boundaries_and_repair_chain(self):
        trace: list[str] = []
        rep = recover_smart(self.case.root, self.case.num_pages,
                            stats=IOStats(), trace=trace)
        self.assertTrue(rep.ok, rep.error)
        self.assertEqual(rep.crc_bad_pages, [5])
        self.assertEqual(len(rep.repairs), 1)
        self.assertEqual(rep.repairs[0].reason, "crc-mismatch")
        self.assertEqual(rep.repairs[0].page, 5)
        # 事务边界：3 个提交（种子/T1/T2），1 个失败者（steal 的 T3）
        ids = self.case.meta["txn_ids"]
        self.assertEqual(set(rep.committed_txns),
                         {ids["init_seed"], ids["committed_3page_a"],
                          ids["committed_torn_flush"]})
        self.assertEqual(rep.loser_txns, [ids["loser_steal_2page"]])
        self.assertEqual(rep.undone_updates, 2)
        # 半写页的 3 条记录（种子+T2 两条）全部强制重放
        self.assertEqual(rep.records_applied, 5)  # p5 三条 + p6/p7 各一条
        self.assertEqual(rep.records_skipped, 12)
        self.assertEqual(rep.page_reads, 8)
        self.assertEqual(rep.page_writes, 5)  # p3,p4 撤销 + p5 修复 + p6,p7 补放
        state, _ = read_disk_state(self.case.root, self.case.num_pages)
        self.assertEqual(compare_expected(state, self.case.expected), [])
        # 链路上必须出现三类事件
        joined = "\n".join(trace)
        self.assertIn("[CHECK-PAGE] page=5", joined)
        self.assertIn("CRC=FAIL:crc-mismatch", joined)
        self.assertIn("[REPAIR]", joined)
        self.assertIn("[UNDO]", joined)

    def test_repeated_replay_is_idempotent_and_zero_writes(self):
        r1 = recover_smart(self.case.root, self.case.num_pages, stats=IOStats())
        self.assertTrue(r1.ok)
        state1, _ = read_disk_state(self.case.root, self.case.num_pages)
        self.assertEqual(compare_expected(state1, self.case.expected), [])

        r2 = recover_smart(self.case.root, self.case.num_pages, stats=IOStats())
        self.assertTrue(r2.ok)
        self.assertEqual(r2.records_applied, 0)
        self.assertEqual(r2.repairs, [])
        self.assertEqual(r2.new_log_records, 0)
        self.assertEqual(r2.page_writes, 0)
        self.assertEqual(r2.records_skipped, r2.data_records)
        state2, _ = read_disk_state(self.case.root, self.case.num_pages)
        self.assertEqual(compare_expected(state2, self.case.expected), [])

        # 第三次仍然一致（验证可任意重复）
        r3 = recover_smart(self.case.root, self.case.num_pages, stats=IOStats())
        self.assertEqual(r3.page_writes, 0)
        state3, _ = read_disk_state(self.case.root, self.case.num_pages)
        self.assertEqual(compare_expected(state3, self.case.expected), [])

    def test_full_replay_with_undo_matches_on_same_crash(self):
        """基线全量重放 + 相同撤销阶段，在集成镜像上也必须得到正确边界。"""
        copy_dir = self.tmp / "full_copy"
        shutil.copytree(self.case.root, copy_dir)
        rep = recover_full(copy_dir, self.case.num_pages, stats=IOStats(),
                           do_undo=True)
        self.assertTrue(rep.ok)
        self.assertEqual(rep.undone_updates, 2)
        state, _ = read_disk_state(copy_dir, self.case.num_pages)
        self.assertEqual(compare_expected(state, self.case.expected), [])


class BackupRestoreTests(unittest.TestCase):
    def test_backup_restore_replays_wal_and_skips_backup_records(self):
        case = build_backup_restore(Path(tempfile.mkdtemp(prefix="pg-bk-")) / "base")
        self.addCleanup(shutil.rmtree, case.root.parent, ignore_errors=True)
        rep = recover_smart(case.root, case.num_pages, stats=IOStats())
        self.assertTrue(rep.ok, rep.error)
        self.assertEqual(rep.records_skipped, 6)   # 备份点内的 6 条种子
        self.assertEqual(rep.records_applied, 4)   # 备份后 4 条更新
        self.assertEqual(rep.page_writes, 4)
        state, _ = read_disk_state(case.root, case.num_pages)
        problems = compare_expected(state, case.expected)
        self.assertEqual(problems, [])
        # 备份清单确实记录了 backup_lsn
        import json
        manifest = json.loads((case.backup_dir / "manifest.json").read_text())
        self.assertGreater(manifest["backup_lsn"], 0)


class TornCommitLogTests(unittest.TestCase):
    def test_torn_commit_frame_forces_rollback(self):
        case = build_torn_commit_log(Path(tempfile.mkdtemp(prefix="pg-tc-")) / "case")
        self.addCleanup(shutil.rmtree, case.root, ignore_errors=True)
        self.assertIsNotNone(case.crash)
        rep = recover_smart(case.root, case.num_pages, stats=IOStats())
        self.assertTrue(rep.ok)
        self.assertIsNotNone(rep.torn_tail)
        self.assertEqual(rep.torn_tail["reason"], "truncated-payload")
        self.assertEqual(rep.loser_txns, [2])
        self.assertEqual(rep.undone_updates, 1)
        state, _ = read_disk_state(case.root, case.num_pages)
        self.assertEqual(compare_expected(state, case.expected), [])


class BenchmarkComparisonTests(unittest.TestCase):
    def test_full_vs_skip_same_result_and_fewer_io(self):
        base = Path(tempfile.mkdtemp(prefix="pg-bench-"))
        self.addCleanup(shutil.rmtree, base, ignore_errors=True)
        case = build_benchmark(base / "bench")
        full_dir = base / "full"
        smart_dir = base / "smart"
        shutil.copytree(case.root, full_dir)
        shutil.copytree(case.root, smart_dir)

        sf = IOStats()
        rf = recover_full(full_dir, case.num_pages, stats=sf)
        ss = IOStats()
        rs = recover_smart(smart_dir, case.num_pages, stats=ss)

        self.assertTrue(rf.ok and rs.ok)
        state_f, _ = read_disk_state(full_dir, case.num_pages)
        state_s, _ = read_disk_state(smart_dir, case.num_pages)
        self.assertEqual(compare_expected(state_f, case.expected), [])
        self.assertEqual(compare_expected(state_s, case.expected), [])

        # 全量重放：每条 UPDATE 一次读 + 一次写
        n_upd = case.meta["update_records"]
        self.assertEqual(rf.records_applied, n_upd)
        self.assertEqual(rf.page_reads, n_upd)
        self.assertEqual(rf.page_writes, n_upd)

        # 智能：每页只读一次；仅半写的 page0 重写
        self.assertEqual(rs.page_reads, case.num_pages)
        self.assertEqual(rs.page_writes, 1)
        self.assertEqual(rs.crc_bad_pages, [0])
        self.assertEqual(len(rs.repairs), 1)
        self.assertGreater(rs.records_skipped, n_upd * 0.8)

        # 节省幅度
        self.assertLess(rs.page_reads / rf.page_reads, 0.1)
        self.assertLess(rs.page_writes / rf.page_writes, 0.01)

        # 智能目录再恢复一次：零页写且结果不变
        rs2 = recover_smart(smart_dir, case.num_pages, stats=IOStats())
        self.assertEqual(rs2.page_writes, 0)
        state_s2, _ = read_disk_state(smart_dir, case.num_pages)
        self.assertEqual(compare_expected(state_s2, case.expected), [])


class CleanAbortTests(unittest.TestCase):
    def test_explicit_abort_restores_slots(self):
        tmp = Path(tempfile.mkdtemp(prefix="pg-abort-"))
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        db = Database(tmp, num_pages=2)
        t = db.begin()
        t.set(0, 0, 1, b"seed")
        t.commit()
        t2 = db.begin()
        t2.set(0, 1, 2, b"evil")
        t2.abort()
        db.close(flush=True)
        state, headers = read_disk_state(tmp, 2)
        self.assertEqual(state.get((0, 0)), (1, b"seed"))
        self.assertNotIn((0, 1), state)
        self.assertTrue(all(h["crc_ok"] for h in headers))


class DiskFaultPrimitivesTests(unittest.TestCase):
    def test_body_half_fault_also_detected_by_crc(self):
        tmp = Path(tempfile.mkdtemp(prefix="pg-bodyhalf-"))
        self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
        path = tmp / "data.bin"
        disk = SimulatedDisk(path, stats=IOStats())
        disk.ensure_pages(2)
        p = Page(1)
        # 数据放在槽位 15（页体后半段），保证半页写覆盖不到它
        p.set_slot(15, 9, b"x" * 64)
        p.page_lsn = 5
        disk.arm_torn_page(1, "body_half")
        with self.assertRaises(PowerLoss):
            disk.write_page(1, p)
        disk.close()
        disk2 = SimulatedDisk(path, stats=IOStats())
        raw = disk2.read_page(1)
        disk2.close()
        page = Page(1, raw)
        ok, reason = page.verify()
        self.assertFalse(ok)
        self.assertEqual(reason, "crc-mismatch")


if __name__ == "__main__":
    unittest.main(verbosity=2)
