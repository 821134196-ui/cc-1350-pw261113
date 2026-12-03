"""页式存储 + WAL 恢复原型（纯标准库）。

模块入口：

* :mod:`pagedstore.page`   —— 固定页格式、页头 page_lsn、整页 CRC；
* :mod:`pagedstore.wal`    —— 前写日志帧、CRC、残缺尾扫描、追加；
* :mod:`pagedstore.disk`   —— 模拟块设备（页头/页体两次段写 + 掉电注入 + I/O 计数）；
* :mod:`pagedstore.engine` —— 事务、WAL 先行、刷页、备份/恢复；
* :mod:`pagedstore.recovery` —— 校验→版本确认跳过→重放→REPAIR/UNDO 记录；
* :mod:`pagedstore.scenarios` —— 半写页/重复重放/多页事务/备份追日志/基准场景。

运行演示：``python3 run_demo.py``
运行测试：``python3 -m unittest discover -s tests -v``
"""
from .page import Page, PAGE_SIZE, HEADER_SIZE, SLOT_COUNT
from .wal import (
    WalLog, ScanResult, scan_wal,
    KIND_BEGIN, KIND_UPDATE, KIND_COMMIT, KIND_ABORT, KIND_UNDO, KIND_REPAIR,
)
from .disk import SimulatedDisk, IOStats
from .engine import Database, Transaction, read_disk_state, restore_backup
from .recovery import recover_smart, recover_full, RecoveryReport
from .scenarios import (
    BuiltCase, build_integrated_crash, build_backup_restore,
    build_benchmark, build_torn_commit_log, compare_expected,
)
from .fault import PowerLoss

__all__ = [
    "Page", "PAGE_SIZE", "HEADER_SIZE", "SLOT_COUNT",
    "WalLog", "ScanResult", "scan_wal",
    "KIND_BEGIN", "KIND_UPDATE", "KIND_COMMIT", "KIND_ABORT",
    "KIND_UNDO", "KIND_REPAIR",
    "SimulatedDisk", "IOStats",
    "Database", "Transaction", "read_disk_state", "restore_backup",
    "recover_smart", "recover_full", "RecoveryReport",
    "BuiltCase", "build_integrated_crash", "build_backup_restore",
    "build_benchmark", "build_torn_commit_log", "compare_expected",
    "PowerLoss",
]

__version__ = "1.0.0"
