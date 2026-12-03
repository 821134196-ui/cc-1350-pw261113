# 页式存储原型：WAL 恢复、半写页校验与版本跳过

一个**纯 Python 标准库**实现的页式存储 + 前写日志（WAL）恢复原型，用来
验证这样一条恢复链路：

> **日志校验（CRC / 残缺尾截断）→ 事务分析（COMMIT 边界）→ 按页
> CRC + `page_lsn` 双重确认决定跳过或重放 → 半写页重建并写 REPAIR
> 修复记录 → 失败者按 before-image 撤销（UNDO/CLR）→ 整页刷回**，
> 并在断电半写页、重复重放、多页事务、备份恢复追日志等场景下核对
> 恢复后的事务边界，最后量化“全量重放”与“确认页版本后跳过”的读写差异。

## 运行

```bash
# 端到端演示（约 3 秒）：构造 4 类崩溃镜像、执行恢复、打印完整链路、
# 写入 artifacts/demo/demo_output.txt 与 artifacts/demo/metrics.json
python3 run_demo.py

# 单元/集成测试（16 个用例，全部离线、使用临时目录）
python3 -m unittest discover -s tests -v
```

无第三方依赖，Python ≥ 3.10（开发环境为 3.11）。

## 需求 → 实现对照

| 任务要求 | 实现与证据 |
| --- | --- |
| 页式存储 | `pagedstore/page.py`：2048B 定长页，64B 页头 + 16 个 72B 定长槽（key/长度/64B 值） |
| 备份恢复后追写前日志 | `pagedstore/engine.py:Database.backup/restore_backup`；场景 `build_backup_restore`：备份数据快照（清单含 `backup_lsn`）→ 备份后事务 → 崩溃 → 用备份覆盖 `data.bin`、保留 `wal.log` → 恢复追放 |
| 可跳过已包含对应更新的页 | `pagedstore/recovery.py:recover_smart`：`CRC 有效 且 page.page_lsn >= 记录 LSN` 才 `[SKIP]`；每页只读一次、脏页只写一次 |
| 页头和内容跨两次写入时不能只按页号/日志号跳过 | 页头 CRC 覆盖**整页**（CRC 字段自身置零），把 `page_lsn/page_id` 与页体绑定；`pagedstore/disk.py` 把页写显式拆成“页头段写 + 页体段写”，支持 `after_header` / `body_half` 掉电；CRC 失败即不信任页头版本，整页按日志重建。针对性反例测试 `PageFormatTests.test_naive_lsn_skip_is_fooled_by_split_header_body` |
| 校验、重放、修复记录串起来 | WAL 每帧 CRC32 + 扫描截断残缺尾（`wal.scan_wal`）；恢复中 CRC 坏页重建后追加 `KIND_REPAIR` 记录（原因/观测旧 LSN/重建 LSN/重放条数），再刷页；演示输出含 `[CHECK-WAL]→[CHECK-PAGE]→[REDO]/[SKIP]→[REPAIR]→[UNDO]→[FLUSH]` 全链路 trace |
| 断电留下半写页 | `build_integrated_crash`（page5 页头新/页体旧）与 `build_benchmark`（page0 同样分裂）、`DiskFaultPrimitivesTests.test_body_half_fault_also_detected_by_crc` |
| 重复重放 | 集成场景与基准场景均连续恢复两次：第二次全部记录凭版本跳过、**零页写、零新日志**，状态不变（`test_repeated_replay_is_idempotent_and_zero_writes`） |
| 多页事务 + 事务边界核对 | 集成场景含 T1 三页提交、T2 四更新/两页（其中一页半写）提交、T3 两页未提交且已被检查点刷盘（steal）；恢复后逐槽比对 15 个期望槽位；T3 两条更新逆序撤销并写 UNDO/CLR |
| 比较全量重放与版本跳过的读写 | `recover_full`（每条 UPDATE 一次读+一次写、无缓存无跳过）vs `recover_smart`，在同一崩溃镜像的两份拷贝上运行；结果见下文实测表与 `artifacts/demo/metrics.json` |

## 关键设计：为什么“看页号/日志号”不够

朴素优化通常写成：

```python
if page.page_lsn >= log_record.lsn:   # 页头说它已经应用过这条日志
    skip()
```

但一次页写在掉电时可能只完成了**页头段**：新页头里的 `page_lsn=21` 和
按新页体算出的 CRC 都已落盘，而页体还是上一版（例如只含种子数据）。
此时上面的判据成立，跳过重放就会丢失 T2 对 page5 的两条更新。

本原型的跳过判据是**双重确认**：

```python
ok, reason = page.verify()          # 整页 CRC：页头与页体必须是同一完整映像
if ok and page.page_lsn >= rec.lsn: # 版本号：该映像确实包含这条更新
    skip
else:
    redo(rec)                       # CRC 坏页忽略其 page_lsn，按页内全部记录重建
```

CRC 是对“除 CRC 字段外的整页字节”计算的，任何页头/页体错配都会使校验
失败。`tests` 中的反例手工构造了 `新页头 + 旧页体` 的混合页，断言：
CRC 失败、`page_lsn` 却已是新版本、朴素谓词会误跳过、安全谓词不跳过。

## 恢复流水线（`pagedstore/recovery.py`）

1. **校验扫描**：顺序解析 WAL 帧（magic/长度/CRC），遇半帧或 CRC 错即停，
   已完整的前缀成为恢复输入，残缺尾写入报告 `torn_tail`。半条 COMMIT
   因此不会让事务被误判提交。
2. **事务分析**：从完整 `COMMIT/ABORT` 记录得到已决事务；出现过 UPDATE
   但无 COMMIT/ABORT 的事务为失败者；已存在的 `UNDO` 记录按 `orig_lsn`
   登记为“已补偿”，保证恢复可重入。
3. **按页重做**：每页只读一次并校验；CRC 有效则逐条用 `page_lsn` 门槛
   跳过/推进；CRC 失败则按该页全部数据记录 LSN 顺序重建，追加
   `REPAIR` 记录并标记脏页。
4. **失败事务撤销**：对每个失败者的 UPDATE 按 LSN 逆序，用载荷中的
   **完整旧槽映像（旧 key + 旧值）** 先追加 `UNDO`(CLR) 记录（fsync），
   再把旧值写回缓冲页并把 `page_lsn` 推进到 UNDO 的 LSN。
5. **统一刷页**：每个被修改的页整页重新密封 CRC 后写回一次（设备层仍
   拆成页头/页体两段写）。

第二次恢复时：所有数据页 CRC 有效且版本号 ≥ 全部数据记录 LSN（包括上轮
UNDO 记录自身的 LSN），已补偿的 `orig_lsn` 不再重复撤销，因此
**页读 = 被触及页数、页写 = 0、日志不再增长**。

## 故障模型

`pagedstore/disk.py` 的 `SimulatedDisk` 用普通文件模拟页设备，
`write_page` 固定执行两次 `pwrite + fsync` 段写，并可武装：

- `arm_torn_page(pid, "after_header")`：页头段落盘后抛 `PowerLoss`
  （新头 + 旧体）；
- `arm_torn_page(pid, "body_half")`：页体只写一半后抛错（混合体）；
- `WalLog.arm_torn_append(n)`：下一条日志帧只写前 N 字节后掉电。

场景脚本捕获 `PowerLoss` 后调用 `Database.abandon_after_crash()`——只关
描述符、**绝不补刷**，从而留下真实的崩溃镜像供恢复处理。所有 I/O 经
`IOStats` 计数（页读/页写、逻辑字节、段写次数、日志字节）。

## 实测结果（本机一次运行，`python3 run_demo.py`）

集成场景（8 页 / 17 条 UPDATE / 4 个事务，page5 半写）首次恢复：

| 指标 | 数值 |
| --- | --- |
| WAL 扫描 | 24 条完整记录，0 残缺 |
| 重放应用 / 版本跳过 | 5 / 12 |
| CRC 坏页 → REPAIR | page5（crc-mismatch，重建 3 条，REPAIR lsn=25） |
| 事务边界 | committed=[1,2,4]（种子/T1/T2），loser=[3]（steal 的 T3），撤销 2 条 |
| 页读 / 页写 | 8 / 5 |
| 第二次恢复 | 跳过 19/19 条数据记录，页读 8、**页写 0**、新日志 0 |

备份恢复场景（6 页）：恢复备份快照后，备份点内 6 条种子记录凭页版本
跳过，备份后 4 条更新重放并写 4 页，10 个期望槽位全部一致。

半 COMMIT 场景：29B 的 COMMIT 帧只写 25B，扫描器报
`truncated-payload @offset=380`；事务 txn=2 判为失败者，redo 应用其
更新后由 UNDO 回滚，状态正确。

**A/B 基准（同一 253 条 UPDATE / 12 页崩溃镜像的两份拷贝，末尾 page0
半写；两边恢复后均与 37 个期望槽位完全一致）：**

| 策略 | 页读 | 页写 | 逻辑读字节 | 逻辑写字节 | 应用/跳过 | 修复页 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 全量重放（逐条读-改-写） | 253 | 253 | 506.0 KiB | 506.0 KiB | 253 / 0 | 0 |
| 版本确认跳过（首次） | **12** | **1** | **24.0 KiB** | **2.0 KiB** | 22 / 231 | 1 |
| 版本确认跳过（再次） | 12 | **0** | 24.0 KiB | **0** | 0 / 253 | 0 |

首次智能恢复相对全量重放：**页读 −95.3%（253→12）、页写 −99.6%
（253→1）**；再次恢复页写降为 0。完整机器可读指标见
`artifacts/demo/metrics.json`，逐步链路见 `artifacts/demo/demo_output.txt`。

## 目录结构

```
pagedstore/
  fault.py       # PowerLoss 模拟掉电
  page.py        # 页格式、page_lsn、整页 CRC、槽位编解码
  wal.py         # WAL 帧/CRC/扫描/追加 + 六类记录载荷
  disk.py        # 模拟块设备（页头/页体段写、故障注入、IOStats）
  engine.py      # Database/Transaction、WAL 先行、刷页、备份恢复、状态读取
  recovery.py    # recover_smart（双重确认流水线）与 recover_full（基线）
  scenarios.py   # 四个可复现崩溃场景 + 状态比对
run_demo.py      # 端到端演示 + A/B 对比 + 产物落盘
tests/test_recovery.py  # 16 个 unittest 用例
artifacts/demo/  # 运行日志、metrics.json 与各场景镜像（运行后生成）
```

## 与真实数据库的差异（原型边界）

- 用逻辑槽位的 after/before 映像做重做/撤销，没有实现物理页镜像
  （full-page write）、脏页表/事务表的检查点、ARIES 分析的完整
  LSN 链与 `prevLSN`；
- “掉电”是进程内确定性故障注入而非真实 kill/断电，I/O 计数是逻辑
  计数而非磁盘实际耗时；
- 单进程、单日志、固定页大小；但核心不变量——**校验绑定页头与页体、
  版本跳过必须以校验通过为前提、COMMIT 决定事务边界、恢复可重入**——
  与真实 WAL 恢复一致，可作为进一步实现 ARIES/MySQL/PostgreSQL 风格
  恢复的骨架。
