# 第二阶段导出合成规模验证

仅合成数据，生产代码路径 `normalize_post → Store.record_page → export_project(csv,xlsx)`。本专项实际API请求为0，socket.connect/connect_ex均在子进程中阻断。没有读取用户凭据或使用真实数据库。真实认证和5万真实研究样本仍未验收。

```bash
.venv/bin/python scripts/phase_b_benchmark.py --report /tmp/bluesky-phase-b-benchmark.json
```

2026-12-02，当前schema4，Python3.9.6、openpyxl3.1.5、macOS arm64。每规模独立子进程／临时目录，一次测量；第二关键词包含每第10个URI，所有请求／数据均为明确合成。数据含中文、表情、换行、引号、公式前缀、原始毫秒时间及0／NULL。

| 独立有效URI | 来源关联 | 页 | 落库秒 | CSV+XLSX正式导出秒 | 实际复读秒 | 峰值RSS MiB | DB MiB | 输出MiB |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 200 | 220 | 3 | 0.014 | 0.175 | 0.084 | 27.75 | 0.57 | 0.50 |
| 1,000 | 1,100 | 11 | 0.060 | 0.727 | 0.387 | 31.67 | 2.25 | 2.04 |
| 50,000 | 55,000 | 550 | 3.037 | 33.176 | 18.615 | 135.94 | 105.63 | 95.69 |

各规模断言实际数据库URI和来源数量、integrity_check和外键完整性。正式导出后实际复读CSV/XLSX主表并逐行确认URI唯一有序、关键词数组对应关系、文本强制字符串和时间精度；复读逐词CSV/XLSX并核对行数；实际复读CSV/XLSX关联长表，确认来源关联总数、复合键唯一顺序及第二词子集合法。不是只读取manifest里的行数。

峰值RSS包括解释器、写入、导出及实际复读，macOS ru_maxrss换算MiB；不代表系统总内存。落库耗时含fixture及规范化；导出耗时含全部三来源、审计、校验清单及CSV/XLSX；复读单列，不混入导出吞吐。数据库大小经WAL checkpoint后测量。每次只测一轮，结果受机器其他任务影响，不做统计置信或性能保证。未运行本阶段10万／50万，旧Phase A规模结果不能替代本阶段CSV+XLSX测量。

小样位于 [examples/synthetic_export](examples/synthetic_export)，3独立URI、4来源、2页，包含CSV/XLSX和清单。所有内容均为合成fixture，不能作为真实研究样本。重新生成需使用新目录，避免覆盖：

```bash
.venv/bin/python scripts/phase_b_benchmark.py --sizes 3 --examples /tmp/bluesky-synthetic-export-new
```

Excel超长字符串、非法XML字符的无损JSONL、行上限分sheet、不同run有效性、声明日期过滤与跨查询窗来源、一致快照中途写入、空数据、旧schema只读及分层父子partial判断由`tests/test_export.py`单独验证。
