# Bluesky 官方 API 研究采集器

**当前版本：v0.2.3（恢复许可与诊断修复）** · [修复报告](docs/v0.2.3_recovery_fix.md) · [继续原运行指南](docs/v0.2.3_user_guide_zh.md)

中文本地研究应用：独立项目、多关键词、自然日与自适应计划、SQLite页事务、暂停恢复、实时覆盖审计、CSV/XLSX导出。仅监听 `127.0.0.1`，使用免费官方认证API；没有云服务、前端构建或外部CDN。

功能验证以离线Mock与合成项目为主；开发中曾有1次使用合成凭据的意外createSession请求（401，搜索0次），未发送用户秘密，详见认证诊断报告。真实认证是否恢复、万条级正常分页能力、至少50,000条主题相关样本及完整研究时段覆盖，均须用户另行授权验收。9,999是未验证候选上界，10,000是疑似报告饱和值，不是已证实的官方结果上限。

## Mac 已有环境启动

```bash
# 在项目仓库根目录打开终端
source .venv/bin/activate
python -m pip install -r requirements.txt
python app.py
```

首次尚无环境时才运行 `python3 -m venv .venv`；不要覆盖其他项目或旧测试环境。实际开发环境 Python3.9.6、atproto0.0.75、httpx0.28.1；依赖以requirements为准。Windows未实机验收。

应用自动打开默认浏览器；也可访问 [本地界面](http://127.0.0.1:8765)。端口冲突时执行 `python app.py --port 8766`。`--no-browser`关闭自动打开；认证与访问暂停始终使用此项目固定的 `config/`。

1. 新建测试或正式空项目，设置日期、时区、逐行关键词及预算。复制配置只复制设置，不搬运测试帖子。
2. 保存配置，离线预览计划。默认美国东部2026-10-01至11-15含首尾，共46天、1,105小时。每个关键词独立规划。
3. 在账号设置中本机录入Handle和**App Password**；明确勾选后“验证并保存凭据”会向官方认证入口联网，成功后才替换旧配置。不在聊天、源码或命令参数输入秘密。
4. 复核计划/预算并勾选本轮真实请求授权，点击“一键开始新运行”。后台依次认证、规划、正常分页、每页保存及覆盖核验，无需另跑discover/fetch。
5. 使用监控、暂停/继续原运行及导出。预算是该run累积总量；耗尽后可显式修改总预算、保存、重新预览授权后继续。改变研究日期或关键词须新运行。

网页刷新或关闭标签页不停止终端中的worker；关闭应用前先点暂停并等状态稳定，再终端Ctrl+C。重启后选择原项目和原运行，预览原配置并授权“继续原运行”；断点从已提交页恢复。不要用“新运行”代替恢复旧运行。迁移v1至v5数据库时，程序先在项目私有目录创建权限受限的数据库备份，再执行schema6迁移与一致性检查；保留备份，真实库及备份不要上传或放入Git。手动留存的恢复材料应放在本机相对目录 `projects/private_recovery/`。

### v0.2.2：Run 1 的预检、等待和终态质量

v0.2.2面向已有项目内的原运行（例如 Run 1）继续采集。继续时保持冻结的研究日期、关键词、排序和切片规则；只有预算可在明确扩大授权后增加。对未知/异常响应失败运行，监控区的“检查并继续原运行”会先显示纯本地预检，包括目标页数/下次页号、跳过与待处理窗口数、配置和数据库检查、备份状态及阻断理由。预检不通过时不发起搜索请求；保留原库和原因，不另建运行来隐藏失败窗口。

搜索请求仍须在本轮明确授权后才会发送。配置区有独立的自动临时等待复选框，默认关闭，和真实请求授权分开；开始或继续时会保存到本运行策略 `automatic_temporary_wait_recovery`。仅在本运行明确启用时，才会对有可信截止时间且未超过每窗次数及跨项目每小时上限的429/临时服务器等待自动恢复。不会猜测缺失的截止时间，也不会无限重试。访问挑战、403、未知期限或超限情况会保持全局暂停；复核官方访问条件、等待截止到达后，才可显式解除并另行授权继续同一运行。监控区显示等待截止、倒计时和本运行/跨项目计数；切换项目或新建运行不能绕过共享访问暂停。

完成页和运行状态只表示采集器处理了保存证据。`window_quality.csv`记录逐窗执行、页链、报告与实际URI数量差异、隔离记录及复核优先级；`daily_coverage.csv`只累计严格页链耗尽且报告匹配的窗口；未核验窗口会让manifest标记partial。`complete_reported`不证明平台全量，也不代表5万条主题相关样本已完成。

详细的 Run 1 恢复、自动等待、迁移和质量口径见[v0.2.2报告](docs/v0.2.2_recovery_and_continuous_run.md)。真实数据库、迁移备份和诊断文件仅留在本机私有目录；如需保存运行报告，使用相对目录 `projects/private_recovery/`，分享前检查文件内容，不公开本机绝对路径。

## 数据位置与导出

- `projects/web/<项目ID>/project.json`：项目配置；同目录 `research.sqlite3`：独立研究库。
- `config/credentials.local.json`、`session.local.json`：明文本地凭据及会话；POSIX目录0700、文件0600，勿上传。全局访问暂停跨项目共享。
- `exports/<项目ID>/<时间戳>/`：每次新的CSV/XLSX快照，包含主表、按词集合、来源长表及审计清单。界面支持run/关键词/UTC日期/结构有效/文本有效筛选。

SQLite来源去重与计数口径见 [数据字典](docs/data_dictionary.md)，操作详情见 [中文教程](docs/user_guide_zh.md)。原始CSV可关闭Excel公式防护，但应由研究程序读取。互动数为采到时快照；结构有效不等于已人工核验主题相关。

## 原 Phase A 命令继续保留

```bash
python pilot.py --stage A1 --plan
python pilot.py --stage A1 --configure --proxy-mode manual --proxy-url http://127.0.0.1:7890
```

`--plan`默认离线；真实预实验仍须终端明确授权及小预算。此入口每阶段建立隔离测试目录，不替代正式项目UI。不要将试采样本搬入正式项目。离线诊断与认证问题以 [诊断报告](docs/auth_diagnostic_report.md) 为准。

## 离线验证

```bash
python -m pytest -p no:cacheprovider -q
mkdir -p projects/private_recovery
python scripts/phase_b_benchmark.py --report projects/private_recovery/phase-b-benchmark.json
```

测试不默认读取真实凭据、不访问平台。第二阶段结果见 [CSV/XLSX合成规模](docs/phase_b_export_benchmark.md) 与 [第二阶段报告](docs/phase_b_development_report.md)，旧Phase A测量留在 [历史离线基准](docs/benchmark.md)，本地Chrome合成截图见 [配置](docs/screenshots/local-synthetic-config.png)、[监控](docs/screenshots/local-synthetic-monitor.png)。真实/离线验收分别记录于阶段报告。
