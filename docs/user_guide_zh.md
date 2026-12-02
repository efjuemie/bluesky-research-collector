# 中文操作教程：Phase A

当前交付的优先目标是小规模、可审计的官方API可行性预实验。真实预实验尚未在开发过程中执行。正式50,000条样本和研究完整覆盖未验收；请先逐项验证A1至A5，再决定后续完整界面及正式采集。

## 1. 首次安装

打开macOS终端，粘贴：

```bash
cd "/Users/efjuemie/Documents/ChatGPT/Bluesky API Crawler"
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python pilot.py --help
```

VS Code可通过“终端→新建终端”执行同样命令。后续打开新终端只需进入目录并激活 `.venv`，无需重复安装。独立环境不影响 `~/Documents/bluesky-test/.venv`。

## 2. 先检查计划

```bash
python pilot.py --stage A1 --plan
```

计划包含原始关键词、UTC起止、单页/分页模式、目标和总预算，不会联网。所有范围使用 `[start,end)`，结束时刻排除；精确时间必须带Z或offset。此预实验入口使用UTC，完整本地时区分段编辑后续在Phase B实现。

研究纳入范围单独以 `--study-start` 和 `--study-end`配置，默认美国东部2026年10月1日至11月16日零点，即UTC `[2026-10-01T04:00:00Z,2026-11-16T05:00:00Z)`。A2的10/5/1分钟只是查询窗口；超出查询上界但仍在研究期内的声明发布时间不会因此被排除。导出提供 `query_time_quality` 和索引时间差诊断。

## 3. 本机授权和账号

```bash
python pilot.py --stage A1 --configure --proxy-mode manual --proxy-url http://127.0.0.1:7890
```

先阅读计划，只有愿意按此计划真实请求时才在提示后输入“同意真实请求”。任何其他输入都会退出。接着在本机终端输入Handle和App Password；密码输入时不显示字符属正常现象。不要将密码、会话、JWT粘贴到聊天、截图、Git或错误报告。

本地配置是明文存储，目录为 `config/`。程序要求macOS/Linux目录权限0700、凭据及会话文件0600。如错误提示权限问题，可在确认路径后执行：

```bash
chmod 700 config
chmod 600 config/credentials.local.json config/session.local.json
```

首次尚无会话文件时只修正实际存在的文件。账号更换使用 `--configure`，会清除旧账号会话；后续正常运行无需再次录入。`--proxy-mode environment`沿用系统环境代理，`direct`直接连接，`manual`使用指定HTTP(S)代理。代理仅用于连通网络。

## 4. 逐步验证

1. A1检查认证、会话恢复及已知窗口单页。报告中 `first_session_mode` 和 `session_restore_check` 区分创建与恢复。
2. A2验证10/5/1分钟的正常分页。历史385/200/38不会作为固定数量要求；重点检查当前返回、独立URI、页数和停止原因。
3. A3先通过 `--plan`复核低热度候选日与关键日的实际范围。可改 `--low-start`、`--low-end`、`--key-start`、`--key-end`和 `--slice-minutes`；默认只验证小范围，不代表完成整个研究日期。
4. A4在两个新测试库分别尝试200及1000条结构有效候选，受同一次命令的共享总预算约束。未达到目标时应评估覆盖与错误，不能自动增加规模。分页按整页提交，目标阈值可能被最后一页少量超过。
5. A5用多个 `--query`传入不同原始查询，检查自动CSV。每个查询独立发送，不合并OR，不扩写。

每一步都需要单独运行和授权，例如：

```bash
python pilot.py --stage A2
python pilot.py --stage A3 --plan
python pilot.py --stage A4 --max-requests 20 --max-minutes 10
python pilot.py --stage A5 --query midterms --query "midterm election"
```

默认预算不是授权扩大请求的依据。超过预算只保存现状；403/429立即停止，先检查官方访问条件。没有明确允许时，不要换账号、代理、端点或改小窗口继续请求。

## 5. 读报告及导出

找到程序最后打印的 `pilot_report.json`绝对路径。报告列出计划和实际执行任务、停止原因、真实API观测计数、去重数量和测试目标是否达到。实际HTTP计数包含SDK自动调用；搜索预算为逻辑调用计数，两者需要分别阅读。已正常结束的搜索分页仍不代表平台全量。

`planned_observations_finished`仅表示当前计划中的观测完成，不是实测验收通过。`coverage_requires_review`表示窗口覆盖需检查，`target_not_reached`表示样本目标未达到，`budget_exhausted`表示预算停止；访问/网络/导出错误也单独记录。上述未完成或失败情形退出码为1；A4的200条阶段未达标不会进入1000条阶段。`run_summary.csv`记录持久化终态。

SQLite位于同目录，A4为 `target-200.sqlite`及 `target-1000.sqlite`，其他阶段为 `test.sqlite`。研究结构有效记录需要合法URI、作者DID、可解析且处于研究区间的声明发布时间，以及可读取正文；媒体空正文与文本有效数分别统计。主题相关性未人工审核。

A5自动产生CSV，其余阶段可运行下面的离线导出。请把占位路径换成实际路径，使用全新输出目录：

```bash
python -m collector.pilot_export "projects/项目/运行/test.sqlite" "exports/新的目录"
```

`posts.csv`为全局去重主表；`by_keyword/`按词输出；`post_keywords.csv`保留关键词关联。多个关键词文件相加会重复计数，综合统计必须按post_uri去重。空值与0区分；默认CSV公式防护会给危险前缀添加单引号，清单说明可逆方式；程序研究处理可另用 `--raw`导出原文，避免直接以Excel打开不可信原始CSV。

## 6. 停止与故障处理

按Ctrl+C停止。每页SQLite事务已提交的数据保留；当前CLI重新运行会新建目录，不自动续接先前库。不要删除旧库来“恢复”，可离线导出已有数据。完整中文界面中的暂停/继续属于后续Phase B。

遇到403/429立即停止并复核官方条件，保存的跨项目暂停仍有效。认证失效先检查App Password及会话。报告只输出安全错误类型；分享问题时不要附带私有配置或完整SDK请求。撤销密码前先停程序，再在官方设置App Passwords中撤销，最后删除本机 `credentials.local.json` 和 `session.local.json`。

只有人工检查官方访问条件并确认已允许恢复时，才运行：

```bash
python pilot.py resume-access
```

此命令仅在本地操作，不读取凭据、不登录、不联网。它取得与采集客户端相同的独占锁，显示暂停原因和服务器截止时间；等待未结束时拒绝恢复，仍有采集进程时也拒绝。提示后输入“已复核官方条件并恢复”才解除暂停；其他输入保留原状态。恢复原因和时间写入私有 `config/access_recovery.local.json`，不会进入研究导出。后续采集需要再次单独授权，不会因解除暂停自动发出请求。不要删除暂停文件来绕过复核。

Windows与XLSX、完整界面及正式采集尚未完成验收，不要以离线测试通过替代这些验收。
