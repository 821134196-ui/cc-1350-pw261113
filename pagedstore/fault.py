"""模拟断电/崩溃时抛出的异常。

原型不真的杀进程，而是在“两次设备段写之间”或“日志追加半帧时”
抛出 :class:`PowerLoss`；此时已经 fsync 的字节留在磁盘文件里，
测试/演示随后用同一个目录重新打开并执行恢复。
"""
from __future__ import annotations


class PowerLoss(Exception):
    """模拟掉电。携带故障点信息，便于场景脚本断言。"""

    def __init__(self, kind: str, page_id: int | None = None,
                 phase: str | None = None, detail: str = ""):
        self.kind = kind
        self.page_id = page_id
        self.phase = phase
        self.detail = detail
        loc = f" page={page_id}" if page_id is not None else ""
        ph = f" phase={phase}" if phase else ""
        super().__init__(f"[SIMULATED POWER LOSS] {kind}{loc}{ph}: {detail}")
